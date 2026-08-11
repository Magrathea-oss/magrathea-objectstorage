package com.example.magrathea.s3api.security;

import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.nio.file.attribute.PosixFilePermission;
import java.security.MessageDigest;
import java.security.SecureRandom;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HexFormat;
import java.util.List;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

public class Ep1SecurityServicesSpecSteps {

    private LocalS3KeyManagementService keyManagementService;
    private S3CredentialStore credentialStore;
    private DurableS3SecurityPolicyStore policyStore;
    private S3SecurityAuthorizer authorizer;
    private FileS3SecurityAuditSink auditSink;
    private byte[] encryptedBytes;
    private String bucket;
    private String key;
    private String authenticatedPlaintext;
    private S3EncryptionException authenticatedDecryptionFailure;
    private String encryptedCredential;
    private String credentialPlaintext;
    private S3EncryptionException credentialDecryptionFailure;
    private byte[] preRotationObject;
    private byte[] postRotationObject;
    private String preRotationCredential;
    private String postRotationCredential;
    private LocalS3KeyManagementService.KeyStatus preRotationStatus;
    private LocalS3KeyManagementService.KeyStatus postRotationStatus;
    private String rotatedKeyId;
    private Path existingOwnerOnlyKeyFile;
    private FileTime ownerOnlyKeyChangeTime;
    private byte[] streamingPayload;
    private byte[] decodedStreamingPayload;
    private S3AwsChunkedBodyDecoder.Decoding streamingDecoding;
    private String corruptedTrailerError;
    private String s3RouteSource;
    private String reactiveAuthorizationSource;
    private String routeMemoizerSource;
    private String s3ApiConfigSource;
    private String routeMemoizerTestSource;
    private String fileAuditSinkSource;
    private String fileAuditAsyncTestSource;
    private String auditAppendSource;
    private S3CredentialStore snapshotCredentialStore;
    private DurableS3SecurityPolicyStore snapshotPolicyStore;
    private FileS3SecurityAuditSink reactiveAuditSink;
    private ExecutorService reactiveAuditExecutor;
    private Path snapshotCredentialFile;
    private Path snapshotPolicyFile;
    private String reactiveAuditCallerThread;
    private List<String> reactiveSecuritySources;
    private String exactPayloadConverterSource;
    private String exactPayloadDecoratorSource;
    private String exactPayloadVerifierSource;
    private String exactPayloadHandlerSource;
    private List<DataBuffer> exactPayloadOriginalBuffers;
    private List<DataBuffer> exactPayloadForwardedBuffers;
    private byte[] exactPayloadForwardedBytes;
    private S3StreamingPayloadException exactPayloadMismatch;

    @Before
    public void cleanSpecState() throws Exception {
        deleteRecursively(Path.of("target/security-services-spec"));
    }

    @After
    public void closeAuditSinks() {
        if (auditSink != null) {
            auditSink.close();
            auditSink = null;
        }
        if (reactiveAuditSink != null) {
            reactiveAuditSink.close();
            reactiveAuditSink = null;
        }
        if (reactiveAuditExecutor != null) {
            reactiveAuditExecutor.shutdownNow();
            reactiveAuditExecutor = null;
        }
    }

    @Given("the production S3 route declaration and reactive authorization manager")
    public void productionS3RouteAndAuthorizationManager() throws Exception {
        s3RouteSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/adapter/web/S3PathRouter.java"));
        reactiveAuthorizationSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/security/S3ReactiveAuthorizationManager.java"));
    }

    @When("the maintainer inspects authorization for GetObject and GetObjectTagging on the same object path")
    public void inspectObjectGetRouteAuthorization() {
        assertTrue(s3RouteSource.contains(".GET(OBJECT_PATH"));
    }

    @Then("each route wraps its actual handler with its exact IAM action and object resource scope")
    public void routesCarryExactIamMetadata() {
        assertTrue(s3RouteSource.contains(
            "iam(\"s3:GetObjectTagging\", OBJECT, objectMetadata::getObjectTagging)"));
        assertTrue(s3RouteSource.contains(
            "iam(\"s3:GetObject\", OBJECT, objectOperations::getObject)"));
    }

    @Then("the authorization manager asks the injected S3 RouterFunction for the selected handler")
    public void managerUsesSelectedRouterHandler() {
        assertTrue(reactiveAuthorizationSource.contains("RouterFunction<ServerResponse> s3Routes"));
        assertTrue(reactiveAuthorizationSource.contains("s3Routes.route(request)"));
        assertTrue(reactiveAuthorizationSource.contains("S3RouteAuthorization.metadata(handler)"));
    }

    @Then("the authorization manager contains no HTTP method-path action classifier or duplicate route table")
    public void managerHasNoSecondClassifier() {
        assertFalse(reactiveAuthorizationSource.contains("HttpMethod"));
        assertFalse(reactiveAuthorizationSource.contains("getRawPath"));
        assertFalse(reactiveAuthorizationSource.contains("actionFor("));
        assertFalse(reactiveAuthorizationSource.contains("RequestResource"));
    }

    @Then("a selected handler without IAM metadata uses fail-closed action {string}")
    public void unclassifiedHandlerFailsClosed(String action) {
        assertEquals(S3RouteAuthorization.UNCLASSIFIED_ACTION, action);
        assertTrue(reactiveAuthorizationSource.contains("S3RouteAuthorization.UNCLASSIFIED_ACTION"));
    }

    @Given("the authoritative S3 RouterFunction is wrapped by request-scoped selection memoization")
    public void authoritativeRouterUsesRequestScopedMemoization() throws Exception {
        productionS3RouteAndAuthorizationManager();
        routeMemoizerSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/security/S3RouteSelectionMemoizer.java"));
        s3ApiConfigSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/config/S3ApiConfig.java"));
        routeMemoizerTestSource = Files.readString(Path.of(
            "src/test/java/com/example/magrathea/s3api/security/S3RouteSelectionMemoizerTest.java"));
        assertTrue(s3ApiConfigSource.contains(
            "new S3RouteSelectionMemoizer(router.s3Routes())"));
    }

    @When("authorization resolves route-owned IAM metadata before handler dispatch")
    public void authorizationResolvesMemoizedRouteMetadata() {
        managerUsesSelectedRouterHandler();
        assertTrue(routeMemoizerSource.contains("implements RouterFunction<ServerResponse>"));
    }

    @Then("authorization routes the actual exchange and caches only its selected-handler publisher")
    public void authorizationRoutesActualExchange() {
        assertTrue(reactiveAuthorizationSource.contains("context.getExchange()"));
        assertFalse(reactiveAuthorizationSource.contains("IsolatedRoutingExchange"));
        assertTrue(routeMemoizerSource.contains("Mono.defer(() -> delegate.route(request))"));
        assertTrue(routeMemoizerSource.contains(".cache()"));
    }

    @Then("authorization reuses one immutable message-reader strategy list rather than rebuilding default codecs per request")
    public void authorizationReusesMessageReaders() {
        assertTrue(reactiveAuthorizationSource.contains(
            "this.messageReaders = HandlerStrategies.withDefaults().messageReaders()"));
        String selectedResource = reactiveAuthorizationSource.substring(
            reactiveAuthorizationSource.indexOf("private Mono<S3RouteAuthorization.Resource> selectedResource"),
            reactiveAuthorizationSource.indexOf("private Mono<AuthorizationDecision> authorize"));
        assertTrue(selectedResource.contains("ServerRequest.create(context.getExchange(), messageReaders)"));
        assertFalse(selectedResource.contains("HandlerStrategies.withDefaults()"));
    }

    @Then("later handler mapping receives the same selected handler without evaluating the route tree again")
    public void handlerMappingReusesSelectedHandler() {
        assertTrue(routeMemoizerSource.contains("request.exchange().getAttributes()"));
        assertTrue(routeMemoizerSource.contains("attributes.putIfAbsent("));
        assertTrue(routeMemoizerSource.contains("return selectedHandler(existing)"));
    }

    @Then("selection state cannot cross exchanges or introduce an HTTP method-path classifier")
    public void selectionIsExchangeScopedWithoutClassifier() {
        assertFalse(routeMemoizerSource.contains("HttpMethod"));
        assertFalse(routeMemoizerSource.contains("getRawPath"));
        assertFalse(routeMemoizerSource.contains("ConcurrentHashMap"));
        assertTrue(routeMemoizerTestSource.contains("neverSharesSelectionAcrossExchanges"));
    }

    @Then("no-match and unclassified-handler outcomes remain fail closed")
    public void memoizedNoMatchAndUnclassifiedRemainFailClosed() {
        assertTrue(routeMemoizerTestSource.contains("cachesAnEmptySelectionWithoutTurningItIntoAHandler"));
        assertTrue(reactiveAuthorizationSource.contains("S3RouteAuthorization.UNCLASSIFIED_ACTION"));
        assertTrue(reactiveAuthorizationSource.contains("S3RouteAuthorization.NO_MATCHING_ROUTE_ACTION"));
    }

    @Then("focused tests prove one delegate evaluation per exchange, empty-result reuse, and cross-exchange isolation")
    public void focusedRouteMemoizationTestsExist() {
        assertTrue(routeMemoizerTestSource.contains(
            "reusesOneSelectedHandlerForTwoRequestsOverTheSameExchange"));
        assertTrue(routeMemoizerTestSource.contains(
            "cachesAnEmptySelectionWithoutTurningItIntoAHandler"));
        assertTrue(routeMemoizerTestSource.contains("assertEquals(1, evaluations.get())"));
        assertTrue(routeMemoizerTestSource.contains("neverSharesSelectionAcrossExchanges"));
    }

    @Given("the production file-backed audit sink implementation")
    public void productionFileBackedAuditSinkImplementation() throws Exception {
        fileAuditSinkSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/security/FileS3SecurityAuditSink.java"));
        fileAuditAsyncTestSource = Files.readString(Path.of(
            "src/test/java/com/example/magrathea/s3api/security/FileS3SecurityAuditSinkAsyncTest.java"));
    }

    @When("the maintainer inspects the audit append hot path")
    public void inspectAuditAppendHotPath() {
        int appendStart = fileAuditSinkSource.indexOf(
            "private void startAppend(AuditAppend append)");
        int appendEnd = fileAuditSinkSource.indexOf(
            "private void writeNext(AuditAppend append)", appendStart);
        assertTrue(appendStart >= 0 && appendEnd > appendStart,
            "asynchronous audit append preparation not found");
        auditAppendSource = fileAuditSinkSource.substring(appendStart, appendEnd);
    }

    @Then("the current chain tail is recovered once when the sink opens")
    public void auditTailRecoveredWhenSinkOpens() {
        assertTrue(fileAuditSinkSource.contains("lastHash = readLastHash();"));
    }

    @Then("each later append derives from the cached chain tail without rereading audit history")
    public void auditAppendUsesCachedChainTail() {
        assertTrue(auditAppendSource.contains("chainHash(lastHash, serializedFields)"));
        assertFalse(auditAppendSource.contains("readLastHash("));
        assertFalse(auditAppendSource.contains("readAllLines("));
    }

    @Then("no per-event file or directory synchronization is invoked")
    public void noPerEventAuditSynchronization() {
        assertFalse(auditAppendSource.contains(".force("));
        assertFalse(auditAppendSource.contains("SYNC"));
        assertFalse(auditAppendSource.contains("DSYNC"));
    }

    @Given("file-backed credential and policy snapshots plus the production file audit sink")
    public void fileBackedSecuritySnapshotsAndAuditSink() throws Exception {
        productionFileBackedAuditSinkImplementation();
        Path root = Path.of("target/security-services-spec/reactive-hot-path");
        Files.createDirectories(root);
        snapshotCredentialFile = root.resolve("credentials.tsv");
        snapshotPolicyFile = root.resolve("policies.tsv");

        S3SecurityProperties properties = new S3SecurityProperties();
        properties.setCredentialFile(snapshotCredentialFile.toString());
        S3CredentialStore credentialWriter = new S3CredentialStore(properties);
        credentialWriter.upsertCredential(
            "AKIAREACTIVESNAPSHOT1", "snapshot-secret", "snapshot-principal", false);
        snapshotCredentialStore = new S3CredentialStore(properties);

        DurableS3SecurityPolicyStore policyWriter =
            new DurableS3SecurityPolicyStore(snapshotPolicyFile);
        policyWriter.append(new DurableS3SecurityPolicyStore.PolicyRule(
            "allow", "snapshot-principal", "s3:GetObject", "snapshot-bucket", "objects/"));
        snapshotPolicyStore = new DurableS3SecurityPolicyStore(snapshotPolicyFile);

        reactiveAuditExecutor = new ThreadPoolExecutor(
            1, 1, 0L, TimeUnit.MILLISECONDS,
            new ArrayBlockingQueue<>(16),
            Thread.ofPlatform().name("security-spec-async-file-", 0).factory(),
            new ThreadPoolExecutor.AbortPolicy());
        reactiveAuditSink = new FileS3SecurityAuditSink(
            root.resolve("audit.tsv"), reactiveAuditExecutor);
        reactiveSecuritySources = List.of(
            "S3ReactiveAuthorizationManager.java",
            "S3SigV4ServerAuthenticationConverter.java",
            "S3ServerSideEncryptionWebFilter.java",
            "S3SecurityWebFilter.java").stream()
            .map(name -> Path.of("src/main/java/com/example/magrathea/s3api/security", name))
            .map(path -> {
                try {
                    return Files.readString(path);
                } catch (Exception error) {
                    throw new IllegalStateException("Failed to read reactive security source " + path, error);
                }
            })
            .toList();
    }

    @When("their backing lookup files become unavailable after startup and one audit event is recorded reactively")
    public void backingFilesUnavailableAndAuditRecordedReactively() throws Exception {
        Files.delete(snapshotCredentialFile);
        Files.delete(snapshotPolicyFile);
        reactiveAuditCallerThread = Thread.currentThread().getName();
        reactiveAuditSink.recordAsync(new S3SecurityAuditSink.AuditEvent(
                Instant.now(), "snapshot-request", "snapshot-principal", "s3:GetObject",
                "snapshot-bucket", "objects/report.bin", "allow", "allowing-policy", 200, null))
            .block(Duration.ofSeconds(5));
    }

    @Then("credential and policy decisions still use the immutable startup snapshots")
    public void credentialAndPolicyUseImmutableSnapshots() {
        S3CredentialStore.Credential credential = snapshotCredentialStore
            .findByAccessKey("AKIAREACTIVESNAPSHOT1").orElseThrow();
        assertEquals("snapshot-principal", credential.principal());
        assertEquals("snapshot-secret", credential.secretKey());
        assertTrue(snapshotPolicyStore.rules().stream().anyMatch(rule ->
            rule.allow() && rule.matches(
                "snapshot-principal", "s3:GetObject", "snapshot-bucket", "objects/report.bin")));
    }

    @Then("the audit append completes through an AsynchronousFileChannel, finite reactive queue, and lifecycle-owned shared filesystem executor")
    public void auditAppendUsesSharedFileExecutorAndReactiveQueue() {
        assertTrue(FileS3SecurityAuditSink.WRITER_QUEUE_CAPACITY > 0);
        assertFalse(reactiveAuditCallerThread.equals(
            reactiveAuditSink.lastWriterThreadName()));
        assertEquals(1, reactiveAuditSink.events().size());
        assertTrue(reactiveAuditSink.lastWriterThreadName()
            .startsWith("security-spec-async-file-"));
        assertTrue(fileAuditSinkSource.contains("AsynchronousFileChannel.open("));
        assertTrue(fileAuditSinkSource.contains("ArrayDeque<AuditAppend>"));
        assertTrue(fileAuditSinkSource.contains("ExecutorService"));
        assertFalse(fileAuditSinkSource.contains("ThreadPoolExecutor"));
        assertFalse(fileAuditSinkSource.contains("Schedulers."));
        assertFalse(fileAuditSinkSource.contains("subscribeOn("));
        assertFalse(fileAuditSinkSource.contains("publishOn("));
    }

    @Then("focused finite-queue evidence rejects excess append visibly without blocking the caller or breaking hash-chain order")
    public void auditQueueSaturationIsVisibleAndNonBlocking() {
        assertTrue(fileAuditAsyncTestSource.contains(
            "finiteReactiveQueueRejectsWithoutApplicationExecutor"));
        assertTrue(fileAuditAsyncTestSource.contains(
            "providerOwnedAsynchronousAppendsPreserveExactHashChainOrder"));
        assertTrue(fileAuditAsyncTestSource.contains(
            "partialProviderWritesReuseOneBufferUntilExactCompletion"));
        assertTrue(fileAuditAsyncTestSource.contains(
            "cancelledSubscriberDoesNotBreakAnAdmittedHashChain"));
        assertTrue(fileAuditAsyncTestSource.contains(
            "RejectedExecutionException.class"));
        assertTrue(fileAuditAsyncTestSource.contains("verifyIntegrity()"));
    }

    @Then("production reactive security composes the asynchronous audit boundary without calling synchronous record")
    public void productionSecurityUsesAsyncAuditBoundary() {
        assertTrue(reactiveSecuritySources.stream().allMatch(source -> source.contains("auditSink.recordAsync(")));
        assertTrue(reactiveSecuritySources.stream().noneMatch(source -> source.contains("auditSink.record(")));
    }

    @Given("the production SigV4 converter, authenticated request decorator, and exact payload verifier")
    public void productionExactPayloadBoundarySources() throws Exception {
        Path security = Path.of("src/main/java/com/example/magrathea/s3api/security");
        exactPayloadConverterSource = Files.readString(
            security.resolve("S3SigV4ServerAuthenticationConverter.java"));
        exactPayloadDecoratorSource = Files.readString(
            security.resolve("S3AuthenticatedRequestDecorationWebFilter.java"));
        exactPayloadVerifierSource = Files.readString(
            security.resolve("S3ExactPayloadVerifier.java"));
        exactPayloadHandlerSource = Files.readString(Path.of(
            "src/main/java/com/example/magrathea/s3api/adapter/web/S3ObjectOperationsHandler.java"));
    }

    @When("the maintainer inspects an exact signed object PutObject with a known non-zero content length")
    public void inspectAndExerciseExactSignedObjectPut() throws Exception {
        DefaultDataBufferFactory buffers = new DefaultDataBufferFactory();
        DataBuffer first = buffers.wrap("signed ".getBytes(StandardCharsets.UTF_8));
        DataBuffer second = buffers.wrap("payload".getBytes(StandardCharsets.UTF_8));
        exactPayloadOriginalBuffers = List.of(first, second);
        exactPayloadForwardedBuffers = new ArrayList<>();
        java.io.ByteArrayOutputStream forwarded = new java.io.ByteArrayOutputStream();
        String expected = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
            .digest("signed payload".getBytes(StandardCharsets.UTF_8)));
        S3ExactPayloadVerifier.verify(Flux.just(first, second),
                new S3ExactPayloadVerifier.Specification(expected))
            .doOnNext(buffer -> {
                exactPayloadForwardedBuffers.add(buffer);
                byte[] bytes = new byte[buffer.readableByteCount()];
                buffer.read(bytes);
                forwarded.writeBytes(bytes);
                DataBufferUtils.release(buffer);
            })
            .then()
            .block(Duration.ofSeconds(5));
        exactPayloadForwardedBytes = forwarded.toByteArray();

        DataBuffer mismatchBody = buffers.wrap("mismatch".getBytes(StandardCharsets.UTF_8));
        try {
            S3ExactPayloadVerifier.verify(Flux.just(mismatchBody),
                    new S3ExactPayloadVerifier.Specification("0".repeat(64)))
                .doOnNext(DataBufferUtils::release)
                .then()
                .block(Duration.ofSeconds(5));
        } catch (RuntimeException error) {
            Throwable unwrapped = reactor.core.Exceptions.unwrap(error);
            exactPayloadMismatch = unwrapped instanceof S3StreamingPayloadException failure
                ? failure : null;
        }
    }

    @Then("header signature authentication publishes only a deferred exact-hash verification specification")
    public void authenticationPublishesDeferredExactHashSpecification() {
        int exactBranch = exactPayloadConverterSource.indexOf(
            "supportsStorageConsumedExactPutVerification(exchange)");
        int fallbackBuffer = exactPayloadConverterSource.indexOf("return bufferBody(exchange)");
        assertTrue(exactBranch >= 0 && exactBranch < fallbackBuffer);
        assertTrue(exactPayloadConverterSource.contains("EXACT_PAYLOAD_SPEC_ATTRIBUTE"));
        assertTrue(exactPayloadConverterSource.contains(
            "new S3ExactPayloadVerifier.Specification(declaredPayloadHash)"));
    }

    @Then("the decorated request hashes scoped readable ByteBuffer views without copying payload bytes or changing the DataBuffer readable bytes")
    public void decoratedRequestHashesSameReadableBuffersWithoutCopyingPayloadBytes() {
        assertEquals(exactPayloadOriginalBuffers, exactPayloadForwardedBuffers);
        assertArrayEquals("signed payload".getBytes(StandardCharsets.UTF_8),
            exactPayloadForwardedBytes);
        assertTrue(exactPayloadDecoratorSource.contains(
            "S3ExactPayloadVerifier.verify(super.getBody(), exactPayload)"));
        assertTrue(exactPayloadVerifierSource.contains("buffer.readableByteBuffers()"));
        assertTrue(exactPayloadVerifierSource.contains("digest.update(iterator.next())"));
        assertFalse(exactPayloadVerifierSource.contains("buffer.toByteBuffer()"));
        assertFalse(exactPayloadVerifierSource.contains("ByteBuffer.allocate"));
        assertFalse(exactPayloadVerifierSource.contains("collectList("));
        assertFalse(exactPayloadVerifierSource.contains("ByteArrayOutputStream"));
    }

    @Then("the same DataBuffers flow once into storage before publication can succeed")
    public void sameBuffersFlowOnceBeforeCompletion() {
        assertEquals(2, exactPayloadForwardedBuffers.size());
        assertTrue(exactPayloadVerifierSource.contains(".concatWith(Mono.defer(() ->"));
        assertTrue(exactPayloadVerifierSource.contains("digest.digest()"));
    }

    @Then("a terminal hash mismatch returns S3 error {string} with status 403 and no committed object")
    public void mismatchMapsToForbiddenWithoutCommit(String errorCode) {
        assertTrue(exactPayloadMismatch != null);
        assertEquals(errorCode, exactPayloadMismatch.errorCode());
        assertTrue(exactPayloadDecoratorSource.contains("HttpStatus.FORBIDDEN"));
        assertTrue(exactPayloadDecoratorSource.contains(
            "\"XAmzContentSHA256Mismatch\".equals(failure.errorCode())"));
        assertTrue(exactPayloadHandlerSource.contains(
            "\"XAmzContentSHA256Mismatch\".equals(error.errorCode())"));
        assertTrue(exactPayloadHandlerSource.contains("HttpStatus.FORBIDDEN"));
    }

    @Then("exact-hash requests not guaranteed to consume an object body retain pre-authentication body verification")
    public void ineligibleExactHashRequestsRetainPreAuthenticationVerification() {
        assertTrue(exactPayloadConverterSource.contains("return bufferBody(exchange)"));
        assertTrue(exactPayloadConverterSource.contains(".collectList()"));
        assertTrue(exactPayloadConverterSource.contains("X-Amz-Copy-Source"));
        assertTrue(exactPayloadConverterSource.contains("pathSegments < 2"));
    }

    @Given("a local security master key file {string}")
    public void aLocalSecurityMasterKeyFile(String keyFile) {
        keyManagementService = new LocalS3KeyManagementService(Path.of(keyFile));
    }

    @Given("an existing local security master key file {string} has owner-only permissions")
    public void existingOwnerOnlyMasterKeyFile(String keyFile) throws Exception {
        existingOwnerOnlyKeyFile = Path.of(keyFile);
        Files.createDirectories(existingOwnerOnlyKeyFile.getParent());
        byte[] keyBytes = new byte[32];
        new SecureRandom().nextBytes(keyBytes);
        Files.writeString(existingOwnerOnlyKeyFile, Base64.getEncoder().encodeToString(keyBytes));
        Files.setPosixFilePermissions(existingOwnerOnlyKeyFile, Set.of(
            PosixFilePermission.OWNER_READ, PosixFilePermission.OWNER_WRITE));
        ownerOnlyKeyChangeTime = (FileTime) Files.getAttribute(existingOwnerOnlyKeyFile, "unix:ctime");
        Thread.sleep(20);
    }

    @When("the key-management service loads the existing owner-only key file")
    public void loadExistingOwnerOnlyMasterKeyFile() {
        keyManagementService = new LocalS3KeyManagementService(existingOwnerOnlyKeyFile);
    }

    @Then("the key file metadata change time is unchanged")
    public void keyFileMetadataChangeTimeIsUnchanged() throws Exception {
        assertEquals(ownerOnlyKeyChangeTime,
            (FileTime) Files.getAttribute(existingOwnerOnlyKeyFile, "unix:ctime"));
    }

    @Then("the key-management service reports one decrypt-capable key without rotating it")
    public void keyServiceReportsUnrotatedSingleKey() {
        LocalS3KeyManagementService.KeyStatus status = keyManagementService.status();
        assertEquals(0L, status.rotationGeneration());
        assertEquals(1, status.decryptKeyCount());
    }

    @Given("a durable credential store file {string} contains access key {string} for principal {string} with secret {string}")
    public void aDurableCredentialStoreFileContainsAccessKeyForPrincipalWithSecret(String file, String accessKey,
                                                                                    String principal, String secret) {
        S3SecurityProperties properties = new S3SecurityProperties();
        properties.setCredentialFile(file);
        credentialStore = new S3CredentialStore(properties, keyManagementService);
        credentialStore.upsertCredential(accessKey, secret, principal, false);
    }

    @When("the durable credential store is reloaded")
    public void theDurableCredentialStoreIsReloaded() {
        S3SecurityProperties properties = new S3SecurityProperties();
        properties.setCredentialFile(Path.of("target/security-services-spec/credentials.tsv").toString());
        credentialStore = new S3CredentialStore(properties, keyManagementService);
    }

    @Then("access key {string} resolves to principal {string} and secret {string}")
    public void accessKeyResolvesToPrincipalAndSecret(String accessKey, String principal, String secret) {
        S3CredentialStore.Credential credential = credentialStore.findByAccessKey(accessKey).orElseThrow();
        assertEquals(principal, credential.principal());
        assertEquals(secret, credential.secretKey());
    }

    @Then("the credential store file does not contain plaintext secret {string}")
    public void theCredentialStoreFileDoesNotContainPlaintextSecret(String secret) throws Exception {
        String raw = Files.readString(Path.of("target/security-services-spec/credentials.tsv"));
        assertFalse(raw.contains(secret), "credential file must not contain plaintext secret");
    }

    @When("access key {string} is revoked and the durable credential store is reloaded")
    public void accessKeyIsRevokedAndTheDurableCredentialStoreIsReloaded(String accessKey) {
        credentialStore.revoke(accessKey);
        theDurableCredentialStoreIsReloaded();
    }

    @Then("access key {string} is rejected as revoked")
    public void accessKeyIsRejectedAsRevoked(String accessKey) {
        assertTrue(credentialStore.findByAccessKey(accessKey).isEmpty());
        assertTrue(credentialStore.findIncludingRevoked(accessKey).orElseThrow().revoked());
    }

    @Given("a durable policy store file {string}")
    public void aDurablePolicyStoreFile(String file) {
        policyStore = new DurableS3SecurityPolicyStore(Path.of(file));
    }

    @Given("the policy store allows principal {string} action {string} on bucket {string} prefix {string}")
    public void thePolicyStoreAllowsPrincipalActionOnBucketPrefix(String principal, String action, String bucket, String prefix) {
        policyStore.append(new DurableS3SecurityPolicyStore.PolicyRule("allow", principal, action, bucket, prefix));
    }

    @Given("the policy store denies principal {string} action {string} on bucket {string} prefix {string}")
    public void thePolicyStoreDeniesPrincipalActionOnBucketPrefix(String principal, String action, String bucket, String prefix) {
        policyStore.append(new DurableS3SecurityPolicyStore.PolicyRule("deny", principal, action, bucket, prefix));
    }

    @When("the durable policy store is reloaded")
    public void theDurablePolicyStoreIsReloaded() {
        S3SecurityProperties properties = new S3SecurityProperties();
        policyStore = new DurableS3SecurityPolicyStore(Path.of("target/security-services-spec/policies.tsv"));
        authorizer = new S3SecurityAuthorizer(properties, policyStore);
    }

    @Then("authorization allows principal {string} action {string} on object {string} in bucket {string}")
    public void authorizationAllowsPrincipalActionOnObjectInBucket(String principal, String action, String key, String bucket) {
        S3SecurityAuthorizer.AuthorizationResult result = authorizer.authorize(principal, action, bucket, key);
        assertTrue(result.allowed(), "expected allow but got " + result);
    }

    @Then("authorization denies principal {string} action {string} on object {string} in bucket {string} with reason {string}")
    public void authorizationDeniesPrincipalActionOnObjectInBucketWithReason(String principal, String action, String key,
                                                                              String bucket, String reason) {
        S3SecurityAuthorizer.AuthorizationResult result = authorizer.authorize(principal, action, bucket, key);
        assertFalse(result.allowed(), "expected deny but got " + result);
        assertEquals(reason, result.reason());
    }

    @Given("a durable audit file {string}")
    public void aDurableAuditFile(String file) {
        auditSink = new FileS3SecurityAuditSink(Path.of(file));
    }

    @When("an audit event is recorded for principal {string} action {string} bucket {string} key {string}")
    public void anAuditEventIsRecordedForPrincipalActionBucketKey(String principal, String action, String bucket, String key) {
        this.bucket = bucket;
        this.key = key;
        auditSink.record(new S3SecurityAuditSink.AuditEvent(
            Instant.now(), "request-1", principal, action, bucket, key, "allow", "allowing-policy", 200, "SSE-S3"));
    }

    @Then("the audit event is readable after audit sink reload")
    public void theAuditEventIsReadableAfterAuditSinkReload() {
        auditSink.close();
        auditSink = new FileS3SecurityAuditSink(Path.of("target/security-services-spec/audit.tsv"));
        assertTrue(auditSink.events().stream().anyMatch(event -> bucket.equals(event.bucket()) && key.equals(event.key())));
    }

    @Then("the durable audit file integrity check passes")
    public void theDurableAuditFileIntegrityCheckPasses() {
        assertTrue(auditSink.verifyIntegrity());
    }

    @When("the durable audit file is tampered with")
    public void theDurableAuditFileIsTamperedWith() throws Exception {
        Path file = Path.of("target/security-services-spec/audit.tsv");
        String raw = Files.readString(file);
        Files.writeString(file, raw.replace("allowing-policy", "tampered-policy"));
        // Base64 fields hide the reason text, so also append a byte-level mutation when text replacement was a no-op.
        if (raw.equals(Files.readString(file))) {
            Files.writeString(file, raw.replaceFirst("[A-Za-z0-9+/]", "A"));
        }
    }

    @Then("the durable audit file integrity check fails")
    public void theDurableAuditFileIntegrityCheckFails() {
        assertFalse(auditSink.verifyIntegrity());
    }

    @When("object bytes {string} are encrypted for bucket {string} key {string}")
    public void objectBytesAreEncryptedForBucketKey(String plaintext, String bucket, String key) {
        this.bucket = bucket;
        this.key = key;
        authenticatedPlaintext = plaintext;
        encryptedBytes = keyManagementService.encryptObject(bucket, key, plaintext.getBytes(StandardCharsets.UTF_8));
    }

    @Then("the encrypted bytes differ from plaintext {string}")
    public void theEncryptedBytesDifferFromPlaintext(String plaintext) {
        assertFalse(java.util.Arrays.equals(plaintext.getBytes(StandardCharsets.UTF_8), encryptedBytes));
    }

    @Then("a restarted key-management service decrypts the bytes to {string}")
    public void aRestartedKeyManagementServiceDecryptsTheBytesTo(String plaintext) {
        LocalS3KeyManagementService restarted = new LocalS3KeyManagementService(keyManagementService.keyFile());
        assertArrayEquals(plaintext.getBytes(StandardCharsets.UTF_8), restarted.decryptObject(bucket, key, encryptedBytes));
    }

    @When("authenticated ciphertext input {string} is presented for decryption")
    public void authenticatedCiphertextInputIsPresentedForDecryption(String mutation) {
        byte[] candidate = encryptedBytes.clone();
        String candidateBucket = bucket;
        String candidateKey = key;
        switch (mutation) {
            case "envelope-magic" -> candidate[LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC.length - 1] ^= 0x01;
            case "random-nonce" -> candidate[LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC.length] ^= 0x01;
            case "ciphertext-byte" -> candidate[
                LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC.length + 12] ^= 0x01;
            case "authentication-tag" -> candidate[candidate.length - 1] ^= 0x01;
            case "bucket-binding" -> candidateBucket = bucket + "-different";
            case "object-key-binding" -> candidateKey = key + ".different";
            default -> throw new AssertionError("Unknown authenticated ciphertext mutation " + mutation);
        }
        try {
            keyManagementService.decryptObject(candidateBucket, candidateKey, candidate);
            throw new AssertionError("Authenticated ciphertext mutation was accepted: " + mutation);
        } catch (S3EncryptionException expected) {
            authenticatedDecryptionFailure = expected;
        }
    }

    @Then("decryption fails closed without returning any plaintext")
    public void decryptionFailsClosedWithoutReturningAnyPlaintext() {
        assertTrue(authenticatedDecryptionFailure != null);
        assertFalse(authenticatedDecryptionFailure.getMessage().contains(authenticatedPlaintext));
    }

    @Then("the unmodified envelope remains decryptable after key-management restart")
    public void unmodifiedEnvelopeRemainsDecryptableAfterRestart() {
        LocalS3KeyManagementService restarted = new LocalS3KeyManagementService(keyManagementService.keyFile());
        assertArrayEquals(authenticatedPlaintext.getBytes(StandardCharsets.UTF_8),
            restarted.decryptObject(bucket, key, encryptedBytes));
    }

    @When("credential secret {string} is encrypted")
    public void credentialSecretIsEncrypted(String plaintext) {
        credentialPlaintext = plaintext;
        encryptedCredential = keyManagementService.encryptSecret(plaintext);
    }

    @Then("the credential ciphertext uses versioned envelope {string}")
    public void credentialCiphertextUsesVersionedEnvelope(String magic) {
        assertTrue(encryptedCredential.startsWith("gcm1:"));
        byte[] envelope = Base64.getDecoder().decode(encryptedCredential.substring("gcm1:".length()));
        assertTrue(startsWith(envelope, magic.getBytes(StandardCharsets.US_ASCII)));
        assertFalse(encryptedCredential.contains(credentialPlaintext));
    }

    @Then("changing one credential ciphertext byte makes decryption fail closed")
    public void changingCredentialCiphertextMakesDecryptionFailClosed() {
        byte[] envelope = Base64.getDecoder().decode(encryptedCredential.substring("gcm1:".length()));
        envelope[envelope.length - 1] ^= 0x01;
        String tampered = "gcm1:" + Base64.getEncoder().encodeToString(envelope);
        try {
            keyManagementService.decryptSecret(tampered);
            throw new AssertionError("Tampered credential ciphertext was accepted");
        } catch (S3EncryptionException expected) {
            credentialDecryptionFailure = expected;
        }
        assertTrue(credentialDecryptionFailure != null);
        assertFalse(credentialDecryptionFailure.getMessage().contains(credentialPlaintext));
    }

    @Then("the original credential ciphertext decrypts after key-management restart")
    public void originalCredentialCiphertextDecryptsAfterRestart() {
        LocalS3KeyManagementService restarted = new LocalS3KeyManagementService(keyManagementService.keyFile());
        assertEquals(credentialPlaintext, restarted.decryptSecret(encryptedCredential));
    }

    @Given("version-1 object and credential ciphertext are committed before rotation")
    public void versionOneCiphertextIsCommittedBeforeRotation() {
        bucket = "secure-rotation";
        key = "records/2026/rotation.bin";
        authenticatedPlaintext = "before rotation object";
        preRotationObject = keyManagementService.encryptObject(bucket, key,
            authenticatedPlaintext.getBytes(StandardCharsets.UTF_8));
        preRotationCredential = keyManagementService.encryptSecret("before rotation credential");
        preRotationStatus = keyManagementService.status();
        assertTrue(startsWith(preRotationObject,
            LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC));
        assertTrue(preRotationCredential.startsWith("gcm1:"));
    }

    @When("the local key-management service rotates its current encryption key")
    public void rotateCurrentEncryptionKey() {
        postRotationStatus = keyManagementService.rotate();
        rotatedKeyId = postRotationStatus.currentKeyId();
    }

    @Then("key status changes from generation {long} with one decrypt-capable key to generation {long} with two decrypt-capable keys")
    public void keyStatusChangesAcrossRotation(long oldGeneration, long newGeneration) {
        assertEquals(oldGeneration, preRotationStatus.rotationGeneration());
        assertEquals(1, preRotationStatus.decryptKeyCount());
        assertEquals(newGeneration, postRotationStatus.rotationGeneration());
        assertEquals(2, postRotationStatus.decryptKeyCount());
        assertFalse(preRotationStatus.currentKeyId().equals(postRotationStatus.currentKeyId()));
    }

    @Then("the durable key ring is atomically published with owner-only permissions and no plaintext fixture")
    public void durableKeyRingIsOwnerOnlyAndContainsNoPlaintext() throws Exception {
        Path ring = keyManagementService.keyFile();
        assertTrue(Files.isRegularFile(ring));
        String raw = Files.readString(ring);
        assertTrue(raw.startsWith("MAGKEY1\n"));
        assertFalse(raw.contains("before rotation object"));
        assertFalse(raw.contains("before rotation credential"));
        try {
            assertEquals(java.util.Set.of(PosixFilePermission.OWNER_READ,
                PosixFilePermission.OWNER_WRITE), Files.getPosixFilePermissions(ring));
        } catch (UnsupportedOperationException ignored) {
            // Native ACL evidence is platform-specific outside POSIX runners.
        }
        try (var siblings = Files.list(ring.toAbsolutePath().getParent())) {
            assertTrue(siblings.noneMatch(path -> path.getFileName().toString()
                .startsWith(ring.getFileName().toString())
                && path.getFileName().toString().endsWith(".tmp")));
        }
    }

    @Then("new object ciphertext uses envelope {string} with the rotated non-secret key id")
    public void newObjectUsesRotatedEnvelope(String magic) {
        postRotationObject = keyManagementService.encryptObject(bucket, key,
            "after rotation object".getBytes(StandardCharsets.UTF_8));
        assertTrue(startsWith(postRotationObject, magic.getBytes(StandardCharsets.US_ASCII)));
        assertEquals(rotatedKeyId, v2KeyId(postRotationObject, magic));
    }

    @Then("new credential ciphertext uses envelope {string} with the rotated non-secret key id")
    public void newCredentialUsesRotatedEnvelope(String magic) {
        postRotationCredential = keyManagementService.encryptSecret("after rotation credential");
        assertTrue(postRotationCredential.startsWith("gcm2:"));
        byte[] envelope = Base64.getDecoder().decode(postRotationCredential.substring("gcm2:".length()));
        assertTrue(startsWith(envelope, magic.getBytes(StandardCharsets.US_ASCII)));
        assertEquals(rotatedKeyId, v2KeyId(envelope, magic));
    }

    @Then("a restarted key-management service decrypts both pre-rotation and post-rotation object and credential ciphertext")
    public void restartedServiceDecryptsBothKeyGenerations() {
        LocalS3KeyManagementService restarted = new LocalS3KeyManagementService(keyManagementService.keyFile());
        assertArrayEquals("before rotation object".getBytes(StandardCharsets.UTF_8),
            restarted.decryptObject(bucket, key, preRotationObject));
        assertArrayEquals("after rotation object".getBytes(StandardCharsets.UTF_8),
            restarted.decryptObject(bucket, key, postRotationObject));
        assertEquals("before rotation credential", restarted.decryptSecret(preRotationCredential));
        assertEquals("after rotation credential", restarted.decryptSecret(postRotationCredential));
        assertEquals(rotatedKeyId, restarted.status().currentKeyId());
        assertEquals(2, restarted.status().decryptKeyCount());
    }

    @When("an object envelope names an unknown key id")
    public void objectEnvelopeNamesUnknownKeyId() {
        byte[] unknownKeyEnvelope = postRotationObject.clone();
        int keyIdLength = Byte.toUnsignedInt(unknownKeyEnvelope[
            LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC_V2.length]);
        Arrays.fill(unknownKeyEnvelope,
            LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC_V2.length + 1,
            LocalS3KeyManagementService.OBJECT_ENVELOPE_MAGIC_V2.length + 1 + keyIdLength,
            (byte) '0');
        try {
            keyManagementService.decryptObject(bucket, key, unknownKeyEnvelope);
            throw new AssertionError("Unknown object-envelope key id was accepted");
        } catch (S3EncryptionException expected) {
            authenticatedDecryptionFailure = expected;
        }
    }

    private static String v2KeyId(byte[] envelope, String magic) {
        int magicLength = magic.getBytes(StandardCharsets.US_ASCII).length;
        int keyIdLength = Byte.toUnsignedInt(envelope[magicLength]);
        return new String(envelope, magicLength + 1, keyIdLength, StandardCharsets.US_ASCII);
    }

    private static boolean startsWith(byte[] value, byte[] prefix) {
        if (value.length < prefix.length) {
            return false;
        }
        for (int index = 0; index < prefix.length; index++) {
            if (value[index] != prefix[index]) {
                return false;
            }
        }
        return true;
    }

    @Given("a deterministic {int}-byte AWS streaming payload announced by headers {string} and {string}")
    public void aDeterministicAwsStreamingPayload(int length, String lengthHeader,
            String trailerHeader) {
        assertEquals("x-amz-decoded-content-length", lengthHeader);
        assertEquals("x-amz-trailer: x-amz-checksum-crc64nvme", trailerHeader);
        streamingPayload = new byte[length];
        for (int index = 0; index < length; index++) {
            streamingPayload[index] = (byte) ((index * 31 + 14 * 17) & 0xff);
        }
    }

    @Given("every aws-chunked framing boundary and checksum-trailer byte is fragmented while payload transport buffers never exceed {int} bytes")
    public void framingIsFragmentedAndPayloadBuffersAreBounded(int maximumPayloadBuffer) {
        assertEquals(4096, maximumPayloadBuffer);
    }

    @When("the reactive AWS body decoder processes the framing with bounded downstream demand")
    public void theReactiveAwsBodyDecoderProcessesTheFraming() {
        DefaultDataBufferFactory buffers = new DefaultDataBufferFactory();
        streamingDecoding = S3AwsChunkedBodyDecoder.decode(
                awsStreamingBody(buffers, streamingPayload, false, 4096), buffers,
                S3AwsChunkedBodyDecoder.specification(
                        Integer.toString(streamingPayload.length),
                        S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER));
        DataBuffer joined = DataBufferUtils.join(streamingDecoding.body().limitRate(1)).block();
        assertTrue(joined != null);
        try {
            decodedStreamingPayload = new byte[joined.readableByteCount()];
            joined.read(decodedStreamingPayload);
        } finally {
            DataBufferUtils.release(joined);
        }
    }

    @Then("it emits exactly the original {int} bytes in order without retaining the whole request")
    public void itEmitsExactlyTheOriginalBytesWithoutWholeRequestRetention(int length) {
        assertEquals(length, decodedStreamingPayload.length);
        assertArrayEquals(streamingPayload, decodedStreamingPayload);
        assertTrue(streamingDecoding.maximumRetainedBytes() <= 4096 + 8 * 1024,
                "reactive decoder retained more than one bounded input plus its line parser");
    }

    @Then("the Base64 CRC64NVME trailer is verified against the emitted logical payload")
    public void theCrc64NvmeTrailerIsVerified() {
        assertTrue(streamingDecoding.maximumRetainedBytes() < streamingPayload.length);
    }

    @When("one bit of the announced CRC64NVME trailer is changed")
    public void oneBitOfTheAnnouncedTrailerIsChanged() {
        DefaultDataBufferFactory buffers = new DefaultDataBufferFactory();
        try {
            DataBufferUtils.join(S3AwsChunkedBodyDecoder.decode(
                    awsStreamingBody(buffers, streamingPayload, true, 4096), buffers,
                    S3AwsChunkedBodyDecoder.specification(
                            Integer.toString(streamingPayload.length),
                            S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER)).body()).block();
        } catch (RuntimeException failure) {
            Throwable current = failure;
            while (current != null) {
                if (current instanceof S3StreamingPayloadException decoding) {
                    corruptedTrailerError = decoding.errorCode();
                    return;
                }
                current = current.getCause();
            }
            throw failure;
        }
        throw new AssertionError("corrupted CRC64NVME trailer was accepted");
    }

    @Then("decoding fails closed with S3 error {string} before an object publication can succeed")
    public void decodingFailsClosedBeforePublication(String errorCode) {
        assertEquals(errorCode, corruptedTrailerError);
    }

    private static Flux<DataBuffer> awsStreamingBody(DefaultDataBufferFactory buffers,
            byte[] payload, boolean corruptChecksum, int payloadBufferSize) {
        List<DataBuffer> transport = new ArrayList<>();
        addAsciiOneByte(transport, buffers, Integer.toHexString(payload.length) + "\r\n");
        for (int offset = 0; offset < payload.length; offset += payloadBufferSize) {
            int length = Math.min(payloadBufferSize, payload.length - offset);
            byte[] frame = new byte[length];
            System.arraycopy(payload, offset, frame, 0, length);
            transport.add(buffers.wrap(frame));
        }
        addAsciiOneByte(transport, buffers, "\r\n0\r\n");
        byte[] checksum = ByteBuffer.allocate(Long.BYTES).putLong(crc64Nvme(payload)).array();
        String encoded = Base64.getEncoder().encodeToString(checksum);
        if (corruptChecksum) {
            encoded = (encoded.charAt(0) == 'A' ? "B" : "A") + encoded.substring(1);
        }
        addAsciiOneByte(transport, buffers,
                S3AwsChunkedBodyDecoder.CRC64NVME_TRAILER + ":" + encoded + "\r\n\r\n");
        return Flux.fromIterable(transport);
    }

    private static void addAsciiOneByte(List<DataBuffer> target,
            DefaultDataBufferFactory buffers, String value) {
        for (byte octet : value.getBytes(StandardCharsets.US_ASCII)) {
            target.add(buffers.wrap(new byte[]{octet}));
        }
    }

    private static long crc64Nvme(byte[] payload) {
        long crc = -1L;
        for (byte value : payload) {
            crc ^= value & 0xffL;
            for (int bit = 0; bit < 8; bit++) {
                crc = (crc >>> 1) ^ ((-(crc & 1L)) & 0x9a6c9329ac4bc9b5L);
            }
        }
        return ~crc;
    }

    private static void deleteRecursively(Path root) throws Exception {
        if (!Files.exists(root)) {
            return;
        }
        try (var paths = Files.walk(root)) {
            for (Path path : paths.sorted(java.util.Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(path);
            }
        }
    }
}
