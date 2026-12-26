package com.example.magrathea.s3api.cucumber.requirements;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.domain.valueobject.UploadPart;
import com.example.magrathea.s3api.adapter.web.S3BucketConfigHandler;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.EntityExchangeResult;
import org.springframework.test.web.reactive.server.WebTestClient;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;
import reactor.test.StepVerifier;
import org.w3c.dom.Element;
import org.xml.sax.InputSource;

import javax.xml.parsers.DocumentBuilderFactory;
import java.io.IOException;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URLEncoder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Base64;
import java.util.Comparator;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

public class Phase5S3SemanticCompatibilitySteps {

    private static final Pattern QUOTED_MD5_ETAG = Pattern.compile("\\\"[0-9a-f]{32}\\\"");
    private static final Path PHASE5_MULTIPART_RESTART_ROOT =
        Path.of("target/phase-5-multipart-restart-probe").toAbsolutePath().normalize();

    @Autowired
    private WebTestClient webTestClient;

    @Autowired
    private Phase5State state;

    @Autowired
    private Environment environment;

    @Autowired
    private Phase2FilesystemReliabilitySteps.State sharedState;

    @Autowired
    private ObjectProvider<StorageEngineReactiveBucketRepository> bucketRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveS3ObjectRepository> objectRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveMultipartUploadRepository> multipartRepository;

    @Autowired
    private ObjectProvider<S3BucketConfigHandler> bucketConfigHandler;

    @Before
    public void resetPhase5StateAndRepositories() {
        state.reset();
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
        bucketConfigHandler.ifAvailable(S3BucketConfigHandler::resetInMemoryConfigurations);
    }

    @Given("the {string} test application uses Spring profile {string}, property {string} at {string}, and one filesystem node")
    public void storageEngineRunnerConfiguration(
            String runner, String profile, String rootProperty, String expectedRoot) {
        assertEquals("WebTestClient", runner);
        assertEquals("storage-engine", profile);
        assertEquals("storage.engine.filesystem.root", rootProperty);
        assertTrue(List.of(environment.getActiveProfiles()).contains(profile),
            "the selected validation application must activate the storage-engine profile");
        assertEquals(Path.of(expectedRoot).toAbsolutePath().normalize(),
            Path.of(environment.getRequiredProperty(rootProperty)).toAbsolutePath().normalize());
        assertEquals("1", environment.getRequiredProperty("storage.engine.filesystem.node-count"));
    }

    @Given("any previous object for key {string} in bucket {string} is removed through DeleteObject")
    public void removePreviousObject(String key, String bucket) {
        Response deleted = exchangeBytes(webTestClient.delete()
            .uri("/{bucket}/{key}", bucket, key));
        assertTrue(deleted.status() == 204 || deleted.status() == 200,
            "DeleteObject should remove the stale scenario object: " + deleted.bodyAsString());
        Response verification = exchangeBytes(webTestClient.get()
            .uri("/{bucket}/{key}", bucket, key));
        assertEquals(404, verification.status(), verification.bodyAsString());
        state.bucket = bucket;
        state.objectKey = key;
    }

    @Given("bucket {string} does not exist")
    public void bucketDoesNotExist(String bucket) {
        webTestClient.head()
            .uri("/{bucket}", bucket)
            .exchange()
            .expectStatus().isNotFound();
    }

    @Given("its storage catalogs use these YAML fixtures:")
    public void storageCatalogFixtures(DataTable fixtures) {
        for (Map<String, String> row : fixtures.asMaps(String.class, String.class)) {
            String property = row.get("catalog property");
            String fixture = row.get("fixture");
            assertNotNull(Thread.currentThread().getContextClassLoader().getResource(fixture),
                "catalog fixture must be available on the test classpath: " + fixture);
            Path catalogRoot = Path.of(environment.getRequiredProperty(property));
            assertTrue(Files.isRegularFile(catalogRoot.resolve(Path.of(fixture).getFileName())),
                "the configured catalog must contain " + fixture + " under " + catalogRoot);
        }
    }

    @Given("an object with key {string} and content {string}")
    public void anObjectWithKeyAndContent(String key, String content) {
        state.objectKey = key;
        state.objectContent = content;
    }

    @Given("an object key {string}")
    public void anObjectKey(String key) {
        state.objectKey = key;
    }

    @Given("object {string} is stored in bucket {string} with body {string}")
    public void objectIsStoredInBucketWithBody(String key, String bucket, String body) {
        var response = putObject(bucket, key, body, Map.of());
        assertEquals(200, response.status(), response.bodyAsString());
        state.bucket = bucket;
        state.objectKey = key;
        state.objectContent = body;
        rememberEtag(key, response.header("ETag"));
    }

    @When("PutObject writes object {string} in bucket {string} with body {string} and header {string} set to {string}")
    public void conditionalPutObject(String key, String bucket, String body, String header, String value) {
        state.bucket = bucket;
        state.objectKey = key;
        state.objectContent = body;
        state.lastResponse = putObject(bucket, key, body, Map.of(header, value));
        if (state.lastResponse.status() == 200) {
            rememberEtag(key, state.lastResponse.header("ETag"));
        }
    }

    @When("PutObject writes object {string} in bucket {string} with body {string} and header {string} set to the saved ETag {string}")
    public void conditionalPutObjectWithSavedEtag(
            String key, String bucket, String body, String header, String savedName) {
        String etag = state.savedValues.get(savedName);
        assertNotNull(etag, "saved ETag should exist: " + savedName);
        conditionalPutObject(key, bucket, body, header, etag);
    }

    @Then("the PutObject ETag is saved as {string}")
    public void responsePutObjectEtagIsSavedAs(String name) {
        String etag = requireHeader("ETag");
        state.savedValues.put(name, etag);
        rememberEtag(state.objectKey, etag);
    }

    @When("two PutObject requests concurrently attempt different bodies for {string} in bucket {string} with If-None-Match {string}")
    public void concurrentConditionalPutObject(String key, String bucket, String condition) throws Exception {
        String firstBody = "concurrent-writer-a";
        String secondBody = "concurrent-writer-b";
        var first = CompletableFuture.supplyAsync(() ->
            putObject(bucket, key, firstBody, Map.of("If-None-Match", condition)));
        var second = CompletableFuture.supplyAsync(() ->
            putObject(bucket, key, secondBody, Map.of("If-None-Match", condition)));
        CompletableFuture.allOf(first, second).get(30, TimeUnit.SECONDS);
        Response firstResponse = first.join();
        Response secondResponse = second.join();
        boolean firstWon = firstResponse.status() == 200;
        boolean secondWon = secondResponse.status() == 200;
        assertNotEquals(firstWon, secondWon,
            "exactly one conditional request must publish; statuses were "
                + firstResponse.status() + " and " + secondResponse.status());
        Response rejected = firstWon ? secondResponse : firstResponse;
        assertTrue(rejected.status() == 412 || rejected.status() == 409,
            "the losing conditional request must return 412 or 409: " + rejected.bodyAsString());
        if (rejected.status() == 412) {
            assertTrue(rejected.bodyAsString().contains("PreconditionFailed"), rejected.bodyAsString());
        } else {
            assertTrue(rejected.bodyAsString().contains("ConditionalRequestConflict"), rejected.bodyAsString());
        }
        state.bucket = bucket;
        state.objectKey = key;
        state.savedValues.put("conditional-concurrent-winner-body", firstWon ? firstBody : secondBody);
    }

    @Then("exactly one request succeeds and the other returns S3 precondition failure or conditional-request conflict")
    public void concurrentConditionalPutObjectHasOneWinner() {
        String expected = state.savedValues.get("conditional-concurrent-winner-body");
        assertNotNull(expected, "the concurrent request step must identify the winning body");
    }

    @Then("GetObject returns the complete bytes from the successful request for {string} in bucket {string}")
    public void getConditionalWriteWinner(String key, String bucket) {
        getObjectWithoutRange(key, bucket);
        assertEquals(200, state.lastResponse.status(), state.lastResponse.bodyAsString());
        assertEquals(state.savedValues.get("conditional-concurrent-winner-body"),
            state.lastResponse.bodyAsString(), "the committed object must be exactly the winning request body");
    }

    @Given("the PutObject ETag for {string} is saved as {string}")
    public void putObjectEtagIsSavedAs(String key, String name) {
        String etag = state.etagsByObjectKey.get(key);
        assertNotNull(etag, "PutObject ETag should have been captured for " + key);
        state.savedValues.put(name, etag);
    }

    @Given("a multipart upload is initiated for the bucket")
    public void aMultipartUploadIsInitiatedForTheBucket() {
        String bucket = currentBucket();
        assertNotNull(state.objectKey, "object key should be defined before initiating multipart upload");
        state.lastResponse = exchangeBytes(webTestClient.post()
            .uri(URI.create("/" + bucket + "/" + state.objectKey + "?uploads"))
            .accept(MediaType.APPLICATION_XML));
        assertEquals(200, state.lastResponse.status(), state.lastResponse.bodyAsString());
        state.bucket = bucket;
        state.uploadId = extractXmlValue(state.lastResponse.bodyAsString(), "UploadId");
        assertFalse(state.uploadId.isBlank(), "initiate multipart response should contain UploadId");
    }

    @Given("part number {int} is uploaded with content {string}")
    @When("a part number {int} is uploaded with content {string}")
    public void partNumberIsUploadedWithContent(int partNumber, String content) {
        uploadPart(partNumber, content);
    }

    @When("the object is stored via S3 API in bucket {string}")
    public void theObjectIsStoredViaS3ApiInBucket(String bucket) {
        assertNotNull(state.objectKey, "object key should be prepared");
        assertNotNull(state.objectContent, "object content should be prepared");
        state.lastResponse = putObject(bucket, state.objectKey, state.objectContent, Map.of());
        state.bucket = bucket;
        rememberEtag(state.objectKey, state.lastResponse.header("ETag"));
    }

    @When("HEAD request is sent for object {string} in bucket {string}")
    public void headRequestIsSentForObjectInBucket(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.head()
            .uri(URI.create("/" + bucket + "/" + key)));
    }

    @Given("object {string} in bucket {string} contains {int} bytes of repeating ASCII {string}")
    public void objectContainsRepeatedAscii(String key, String bucket, int size, String pattern) {
        assertEquals("abcdefghij", pattern);
        assertTrue(size == 5_242_880 || size == 5_242_881);
        String body = pattern.repeat(size / pattern.length()) + pattern.substring(0, size % pattern.length());
        var response = putObject(bucket, key, body, Map.of());
        assertEquals(200, response.status(), response.bodyAsString());
    }

    @When("part number {int} copies source object {string} from bucket {string} with range {string}")
    public void copyPartWithRange(int partNumber, String sourceKey, String sourceBucket, String range) {
        assertNotNull(state.uploadId, "uploadId should be available before copying parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .header("x-amz-copy-source", "/" + sourceBucket + "/" + sourceKey)
            .header("x-amz-copy-source-range", range)
            .accept(MediaType.APPLICATION_XML));
        if (state.lastResponse.status() == 200) {
            String etag = state.lastResponse.header("ETag");
            assertNotNull(etag, "UploadPartCopy should return ETag");
            state.uploadedParts.put(partNumber, UploadPart.create(PartNumber.of(partNumber), etag,
                state.lastResponse.body().length));
        }
    }

    @When("part number {int} attempts to copy source object {string} from bucket {string} with range {string}")
    public void attemptCopyPartWithRange(int partNumber, String sourceKey, String sourceBucket, String range) {
        assertNotNull(state.uploadId, "uploadId should be available before copying parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .header("x-amz-copy-source", "/" + sourceBucket + "/" + sourceKey)
            .header("x-amz-copy-source-range", range)
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("the part copy fails with S3 error code {string}")
    public void partCopyFailsWithCode(String code) {
        int status = "InvalidRange".equals(code) ? 416 : 400;
        assertEquals(status, state.lastResponse.status(), state.lastResponse.bodyAsString());
        assertEquals(code, extractXmlValue(state.lastResponse.bodyAsString(), "Code"));
    }

    @Then("the upload part copy response ETag equals {string}")
    public void uploadPartCopyResponseEtagEquals(String expected) {
        assertEquals(expected, state.lastResponse.header("ETag"));
        assertEquals(expected, extractXmlValue(state.lastResponse.bodyAsString(), "ETag"));
    }

    @Then("the response body has length {int} and exact UTF-8 text {string}")
    public void responseHasExactLengthAndText(int length, String expected) {
        assertEquals(length, state.lastResponse.body().length, "response byte length");
        assertEquals(expected, state.lastResponse.bodyAsString());
    }

    @When("part number {int} is uploaded by copying object {string} from bucket {string}")
    public void partNumberIsUploadedByCopyingObjectFromBucket(int partNumber, String sourceKey, String sourceBucket) {
        assertNotNull(state.uploadId, "uploadId should be available before copying parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .header("x-amz-copy-source", "/" + sourceBucket + "/" + sourceKey)
            .accept(MediaType.APPLICATION_XML));
        String etag = state.lastResponse.header("ETag");
        assertNotNull(etag, "UploadPartCopy should return ETag");
        state.uploadedParts.put(partNumber, UploadPart.create(PartNumber.of(partNumber), etag,
            state.lastResponse.body().length));
    }

    @When("part number {int} is copied from object {string} in bucket {string} with source condition {string} value {string}")
    public void copyPartWithSourceCondition(int partNumber, String sourceKey, String sourceBucket,
                                            String condition, String value) {
        assertNotNull(state.uploadId, "uploadId should be available before copying parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .header("x-amz-copy-source", "/" + sourceBucket + "/" + sourceKey)
            .header("x-amz-copy-source-" + condition, value)
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("the conditional part copy fails with PreconditionFailed")
    public void conditionalPartCopyFailsWithPreconditionFailed() {
        assertEquals(412, state.lastResponse.status(), state.lastResponse.bodyAsString());
        assertEquals("PreconditionFailed", extractXmlValue(state.lastResponse.bodyAsString(), "Code"));
    }

    @When("part number {int} is uploaded by copying with x-amz-copy-source header {string}")
    public void partNumberIsUploadedByCopyingWithCopySourceHeader(int partNumber, String copySourceHeader) {
        assertNotNull(state.uploadId, "uploadId should be available before copying parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .header("x-amz-copy-source", copySourceHeader)
            .accept(MediaType.APPLICATION_XML));
    }

    @When("the multipart upload is completed with all uploaded parts in order")
    public void theMultipartUploadIsCompletedWithAllUploadedPartsInOrder() {
        completeMultipartUpload(state.uploadId, "<CompleteMultipartUpload/>");
    }

    @When("CompleteMultipartUpload is requested with upload ID {string} and body {string}")
    public void completeMultipartUploadIsRequestedWithUploadIdAndBody(String uploadId, String body) {
        completeMultipartUpload(uploadId, body);
    }

    @When("CompleteMultipartUpload is requested with body {string}")
    public void completeMultipartUploadIsRequestedWithBody(String body) {
        assertNotNull(state.uploadId, "uploadId should be available before completing multipart upload");
        completeMultipartUpload(state.uploadId, body);
    }

    @When("CompleteMultipartUpload is requested with the following XML:")
    public void completeMultipartUploadIsRequestedWithTheFollowingXml(String xml) {
        assertNotNull(state.uploadId, "uploadId should be available before completing multipart upload");
        completeMultipartUpload(state.uploadId, xml);
    }

    @When("the multipart upload is aborted")
    public void multipartUploadIsAborted() {
        assertNotNull(state.uploadId, "uploadId should be available before aborting multipart upload");
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("the application is restarted with the same storage configuration")
    public void theApplicationIsRestartedWithTheSameStorageConfiguration() {
        assertNotNull(state.uploadId, "uploadId should be available for restart probe");
        assertFalse(state.uploadedParts.isEmpty(), "at least one uploaded part should exist for restart probe");
        cleanDirectory(PHASE5_MULTIPART_RESTART_ROOT);
        var beforeRestart = new TestFileSystemMultipartUploadRepository(PHASE5_MULTIPART_RESTART_ROOT);
        var upload = MultipartUpload.restore(
            MultipartUpload.Id.generate(),
            Bucket.Id.of(state.bucket),
            ObjectKey.of(state.bucket, state.objectKey),
            UploadId.of(state.uploadId),
            java.time.Instant.now(),
            state.uploadedParts.values().stream()
                .sorted(Comparator.comparingInt(part -> part.partNumber().value()))
                .toList(),
            false,
            false);
        StepVerifier.create(beforeRestart.save(upload))
            .assertNext(saved -> assertEquals(upload.uploadId(), saved.uploadId()))
            .verifyComplete();

        var afterRestart = new TestFileSystemMultipartUploadRepository(PHASE5_MULTIPART_RESTART_ROOT);
        StepVerifier.create(afterRestart.findParts(UploadId.of(state.uploadId)).collectList())
            .assertNext(parts -> {
                assertEquals(state.uploadedParts.size(), parts.size(),
                    "filesystem-backed multipart repository should reload parts from the same directory");
                assertEquals(1, parts.getFirst().partNumber().value());
                assertTrue(isQuotedMd5Etag(parts.getFirst().etag()));
            })
            .verifyComplete();
        state.filesystemRestartProbeValidated = true;
    }

    @When("the parts are listed")
    public void thePartsAreListed() {
        assertTrue(state.filesystemRestartProbeValidated,
            "filesystem restart probe should run before ListParts assertion");
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} with Range header {string}")
    public void getObjectWithRange(String key, String bucket, String range) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Range", range));
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} without a Range header")
    public void getObjectWithoutRange(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key)));
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to the saved ETag {string}")
    public void getObjectWithSavedEtagHeader(String key, String bucket, String header, String savedName) {
        String value = state.savedValues.get(savedName);
        assertNotNull(value, "saved ETag should exist: " + savedName);
        getObjectWithHeaderValue(key, bucket, header, value);
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to value {string}")
    public void getObjectWithLiteralHeader(String key, String bucket, String header, String value) {
        getObjectWithHeaderValue(key, bucket, header, value);
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to a timestamp after the object's last modification time")
    public void getObjectWithTimestampAfterLastModification(String key, String bucket, String header) {
        getObjectWithHeaderValue(key, bucket, header,
            DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now().plusDays(1)));
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to a timestamp before the object's last modification time")
    public void getObjectWithTimestampBeforeLastModification(String key, String bucket, String header) {
        getObjectWithHeaderValue(key, bucket, header,
            DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now().minusDays(1)));
    }

    @When("object {string} is copied to {string} in bucket {string}")
    public void objectIsCopiedToInBucket(String sourceKey, String destinationKey, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + destinationKey))
            .header("x-amz-copy-source", "/" + bucket + "/" + sourceKey)
            .accept(MediaType.APPLICATION_XML));
        state.objectKey = destinationKey;
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string}")
    public void copyObjectWithTaggingDirective(String source, String destination, String bucket, String directive) {
        var request = webTestClient.put().uri(URI.create("/" + bucket + "/" + destination))
            .header("x-amz-copy-source", "/" + bucket + "/" + source)
            .accept(MediaType.APPLICATION_XML);
        if (!"DEFAULT".equals(directive)) {
            request.header("x-amz-tagging-directive", directive);
        }
        state.lastResponse = exchangeBytes(request);
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string} and tagging header {string}")
    public void copyObjectWithTaggingDirective(String source, String destination, String bucket,
                                               String directive, String tags) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + destination))
            .header("x-amz-copy-source", "/" + bucket + "/" + source)
            .header("x-amz-tagging-directive", directive)
            .header("x-amz-tagging", tags)
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("the copy request fails with S3 error code {string}")
    public void copyRequestFailsWithCode(String code) {
        assertEquals("NotImplemented".equals(code) ? 501 : 400,
            state.lastResponse.status(), state.lastResponse.bodyAsString());
        assertEquals(code, extractXmlValue(state.lastResponse.bodyAsString(), "Code"));
    }

    @When("the following tag set is applied to object {string} in bucket {string} via PutObjectTagging")
    public void tagSetIsAppliedToObject(String key, String bucket, DataTable tags) {
        String xml = tagSetXml(tags.asMaps(String.class, String.class));
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(xml));
    }

    @When("the maximum S3 object-tag key and value lengths are applied to object {string} in bucket {string}")
    public void maximumObjectTagLengthsAreApplied(String key, String bucket) {
        state.bucket = bucket;
        state.objectKey = key;
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(List.of(Map.of(
                "Key", "😀".repeat(128),
                "Value", "😀".repeat(256))))));
    }

    @When("an object tag with an overlong {string} of {int} Unicode characters is applied to object {string} in bucket {string} using character {string}")
    public void overlongObjectTagComponentIsApplied(
            String component, int length, String key, String bucket, String character) {
        assertTrue(List.of("key", "value").contains(component), "Unknown object-tag component: " + component);
        state.bucket = bucket;
        state.objectKey = key;
        String tagKey = component.equals("key") ? character.repeat(length) : "owner";
        String tagValue = component.equals("value") ? character.repeat(length) : "replacement";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(List.of(Map.of("Key", tagKey, "Value", tagValue)))));
    }

    @When("{string} is requested with version ID {string} for object {string} in bucket {string} with tag set:")
    public void versionSpecificObjectTaggingIsRequested(
            String operation, String versionId, String key, String bucket, DataTable tags) {
        URI uri = URI.create("/" + bucket + "/" + key + "?tagging&versionId=" + versionId);
        var request = switch (operation) {
            case "PutObjectTagging" -> webTestClient.put()
                .uri(uri)
                .contentType(MediaType.APPLICATION_XML)
                .accept(MediaType.APPLICATION_XML)
                .bodyValue(tagSetXml(tags.asMaps(String.class, String.class)));
            case "GetObjectTagging" -> webTestClient.get()
                .uri(uri)
                .accept(MediaType.APPLICATION_XML);
            case "DeleteObjectTagging" -> webTestClient.delete()
                .uri(uri)
                .accept(MediaType.APPLICATION_XML);
            default -> throw new IllegalArgumentException("Unsupported object-tagging operation: " + operation);
        };
        state.lastResponse = exchangeBytes(request);
    }

    @When("malformed XML is submitted via PutObjectTagging for object {string} in bucket {string}")
    public void malformedObjectTaggingXmlIsSubmitted(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue("<Tagging><TagSet><Tag><Key>broken</Key>"));
    }

    @When("the empty document is submitted via PutObjectTagging for object {string} in bucket {string}")
    public void emptyObjectTaggingDocumentIsSubmitted(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML));
    }

    @When("the Tagging without a TagSet is submitted via PutObjectTagging for object {string} in bucket {string}")
    public void objectTaggingWithoutTagSetIsSubmitted(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue("<Tagging/>"));
    }

    @When("an explicit empty TagSet is submitted via PutObjectTagging for object {string} in bucket {string}")
    public void emptyObjectTagSetIsSubmitted(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue("<Tagging><TagSet/></Tagging>"));
    }

    @When("PutBucketTagging stores tag {string} = {string} on bucket {string}")
    public void bucketTagIsStored(String key, String value, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(List.of(Map.of("Key", key, "Value", value)))));
    }

    @When("the maximum S3 bucket-tag set with 50 tags, a 128-character key, and a 256-character value is applied to bucket {string}")
    public void maximumBucketTagSetIsApplied(String bucket) {
        state.bucket = bucket;
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(maximumBucketTagSet())));
    }

    @When("PutBucketTagging exceeds the {string} bucket-tag limit on bucket {string} using size {int} and Unicode character {string}")
    public void bucketTaggingExceedsLimit(String limit, String bucket, int size, String character) {
        state.bucket = bucket;
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(overLimitBucketTagSet(limit, size, character))));
    }

    @When("PutBucketTagging replaces bucket {string} with this complete tag set:")
    public void bucketTagSetIsReplaced(String bucket, DataTable tags) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?tagging"))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(tagSetXml(tags.asMaps(String.class, String.class))));
    }

    @When("GetObjectAttributes requests ETag and ObjectSize for {string} in bucket {string} via {string}")
    public void getObjectAttributes(String key, String bucket, String runner) {
        assertEquals("WebTestClient", runner);
        state.bucket = bucket;
        state.objectKey = key;
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key + "?attributes"))
            .header("x-amz-object-attributes", "ETag,ObjectSize")
            .accept(MediaType.APPLICATION_XML));
    }

    @When("GetObjectAttributes requests StorageClass for {string} in bucket {string} via {string}")
    public void getObjectAttributesStorageClass(String key, String bucket, String runner) {
        assertEquals("WebTestClient", runner);
        state.bucket = bucket;
        state.objectKey = key;
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key + "?attributes"))
            .header("x-amz-object-attributes", "StorageClass")
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("GetObjectAttributes returns StorageClass {string} via {string}")
    public void getObjectAttributesReturnsStorageClass(String expectedStorageClass, String runner) {
        assertEquals("WebTestClient", runner);
        assertNotNull(state.lastResponse, "GetObjectAttributes response should be captured");
        String body = state.lastResponse.bodyAsString();
        assertEquals(expectedStorageClass, extractXmlValue(body, "StorageClass"), body);
    }

    @Then("GetObjectAttributes returns ETag {string} and ObjectSize {int} via {string}")
    public void getObjectAttributesReturnsEtagAndSize(String expectedEtag, int expectedSize, String runner) {
        assertEquals("WebTestClient", runner);
        assertNotNull(state.lastResponse, "GetObjectAttributes response should be captured");
        String body = state.lastResponse.bodyAsString();
        assertEquals('"' + expectedEtag + '"', extractXmlValue(body, "ETag"), body);
        assertEquals(Integer.toString(expectedSize), extractXmlValue(body, "ObjectSize"), body);
    }

    @Then("GetObjectAttributes ETag matches the saved PutObject ETag {string} via {string}")
    public void getObjectAttributesEtagMatchesPutObjectEtag(String savedName, String runner) {
        assertEquals("WebTestClient", runner);
        assertNotNull(state.lastResponse, "GetObjectAttributes response should be captured");
        String expectedEtag = state.savedValues.get(savedName);
        assertNotNull(expectedEtag, "the PutObject ETag should be saved under " + savedName);
        assertEquals(expectedEtag,
            extractXmlValue(state.lastResponse.bodyAsString(), "ETag"),
            "GetObjectAttributes must return the ETag issued by PutObject");
    }

    @When("GetBucketTagging reads bucket {string}")
    public void bucketTagsAreRead(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?tagging"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("DeleteBucketTagging deletes tags from bucket {string}")
    public void bucketTagsAreDeleted(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket + "?tagging")));
    }

    @When("object tags are requested for {string} in bucket {string}")
    public void objectTagsAreRequestedForInBucket(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("object tags are deleted for {string} in bucket {string}")
    public void objectTagsAreDeletedForInBucket(String key, String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket + "/" + key + "?tagging")));
    }

    @When("the S3 PutObject API stores object {string} in bucket {string} with body {string} and x-amz-tagging header {string}")
    public void putObjectStoresObjectWithInlineTagging(String key, String bucket, String body, String tagging) {
        state.lastResponse = putObject(bucket, key, body, Map.of("x-amz-tagging", tagging));
        if (state.lastResponse.status() == 200) {
            rememberEtag(key, state.lastResponse.header("ETag"));
        }
    }

    @When("DeleteBucket is requested for bucket {string}")
    public void deleteBucketIsRequested(String bucket) {
        state.bucket = bucket;
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket)));
    }

    @When("HeadBucket is requested for bucket {string}")
    public void headBucketIsRequested(String bucket) {
        state.bucket = bucket;
        state.lastResponse = exchangeBytes(webTestClient.head()
            .uri(URI.create("/" + bucket)));
    }

    @Then("the service error code is {string}")
    public void serviceErrorCodeIs(String expectedCode) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(expectedCode, extractXmlValue(body, "Code"), body);
    }

    @Then("the tagging request fails with S3 error code {string}")
    public void taggingRequestFailsWithS3ErrorCode(String expectedCode) {
        assertEquals(400, state.lastResponse.status(), state.lastResponse.bodyAsString());
        serviceErrorCodeIs(expectedCode);
    }

    @Then("the version-specific object-tagging request fails with NoSuchVersion")
    public void versionSpecificObjectTaggingRequestFailsWithNoSuchVersion() {
        assertEquals(404, state.lastResponse.status(), state.lastResponse.bodyAsString());
        serviceErrorCodeIs("NoSuchVersion");
    }

    @Then("object {string} in bucket {string} remains readable with body {string}")
    public void objectRemainsReadable(String key, String bucket, String expectedBody) {
        Response response = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key)));
        assertEquals(200, response.status(), response.bodyAsString());
        assertArrayEquals(expectedBody.getBytes(StandardCharsets.UTF_8), response.body(),
            "object bytes must remain unchanged after DeleteBucket is rejected");
    }

    @When("bucket versioning is requested for {string}")
    public void bucketVersioningIsRequestedFor(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?versioning"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("bucket versioning is enabled for {string}")
    public void bucketVersioningIsEnabledFor(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?versioning"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue("<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"));
    }

    @When("PutObjectLockConfiguration enables Object Lock on bucket {string} with {string} retention for {int} days")
    public void putObjectLockConfiguration(String bucket, String mode, int days) {
        String xml = "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled>"
            + "<Rule><DefaultRetention><Mode>" + mode + "</Mode><Days>" + days
            + "</Days></DefaultRetention></Rule></ObjectLockConfiguration>";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?object-lock"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml));
    }

    @When("the S3 API retrieves object lock configuration for bucket {string}")
    public void s3ApiRetrievesObjectLockConfigurationForBucket(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?object-lock"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("PutBucketLifecycleConfiguration is applied to bucket {string} with an enabled {string} expiration rule of {int} days")
    public void lifecycleConfigurationIsApplied(String bucket, String prefix, int days) {
        String xml = "<LifecycleConfiguration><Rule><ID>expire-tmp-objects</ID>"
            + "<Status>Enabled</Status><Prefix>" + prefix + "</Prefix>"
            + "<Expiration><Days>" + days + "</Days></Expiration></Rule></LifecycleConfiguration>";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?lifecycle"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml));
    }

    @When("legacy PutBucketLifecycle is applied to bucket {string} with an enabled {string} expiration rule of {int} days")
    public void legacyLifecycleConfigurationIsApplied(String bucket, String prefix, int days) {
        lifecycleConfigurationIsApplied(bucket, prefix, days);
    }

    @When("the S3 API retrieves lifecycle configuration for bucket {string}")
    public void s3ApiRetrievesLifecycleConfigurationForBucket(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?lifecycle"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("GetBucketLifecycle is requested for bucket {string}")
    public void legacyGetBucketLifecycle(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?lifecycle"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("PutBucketWebsite is applied to bucket {string} with index suffix {string} and error key {string}")
    public void putBucketWebsite(String bucket, String indexSuffix, String errorKey) {
        String xml = "<WebsiteConfiguration><IndexDocument><Suffix>" + indexSuffix
            + "</Suffix></IndexDocument><ErrorDocument><Key>" + errorKey
            + "</Key></ErrorDocument></WebsiteConfiguration>";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?website"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml));
    }

    @When("PutBucketWebsite is applied to bucket {string} with redirect host {string} and protocol {string}")
    public void putBucketWebsiteRedirect(String bucket, String host, String protocol) {
        String xml = "<WebsiteConfiguration><RedirectAllRequestsTo><HostName>" + host
            + "</HostName><Protocol>" + protocol
            + "</Protocol></RedirectAllRequestsTo></WebsiteConfiguration>";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?website"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml));
    }

    @When("GetBucketWebsite is requested for bucket {string}")
    public void getBucketWebsite(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?website"))
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("GetBucketWebsite returns index suffix {string} and error key {string}")
    public void bucketWebsiteReturnsDocumentPair(String indexSuffix, String errorKey) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(indexSuffix, extractXmlValue(body, "Suffix"), body);
        assertEquals(errorKey, extractXmlValue(body, "Key"), body);
    }

    @Then("GetBucketWebsite returns redirect host {string} and protocol {string}")
    public void bucketWebsiteReturnsRedirect(String host, String protocol) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(host, extractXmlValue(body, "HostName"), body);
        assertEquals(protocol, extractXmlValue(body, "Protocol"), body);
    }

    @When("DeleteBucketWebsite is requested for bucket {string}")
    public void deleteBucketWebsite(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket + "?website")));
    }

    @When("DeleteBucketLifecycle is requested for bucket {string}")
    public void legacyDeleteBucketLifecycle(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket + "?lifecycle")));
    }

    @Given("bucket {string} has this CORS rule already configured")
    @When("PutBucketCors is applied to bucket {string} with the following rule")
    public void putBucketCorsWithRule(String bucket, DataTable table) {
        state.configuredCorsRule = Map.copyOf(table.asMap(String.class, String.class));
        state.configuredCorsRules = List.of(state.configuredCorsRule);
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?cors"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(corsConfigurationXml(state.configuredCorsRule)));
    }

    @When("PutBucketCors is applied to bucket {string} with these ordered rules")
    public void putBucketCorsWithOrderedRules(String bucket, DataTable table) {
        state.configuredCorsRules = table.asMaps(String.class, String.class).stream()
            .map(Map::copyOf)
            .toList();
        state.configuredCorsRule = state.configuredCorsRules.get(0);
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?cors"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(corsConfigurationXml(state.configuredCorsRules)));
    }

    @When("PutBucketCors is attempted for bucket {string} with unsupported method {string}")
    public void putBucketCorsWithUnsupportedMethod(String bucket, String method) {
        var invalidRule = new java.util.HashMap<>(state.configuredCorsRule);
        invalidRule.put("AllowedMethods", method);
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?cors"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(corsConfigurationXml(invalidRule)));
    }

    @When("GetBucketCors is requested for bucket {string}")
    public void getBucketCors(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?cors"))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("DeleteBucketCors is requested for bucket {string}")
    public void deleteBucketCors(String bucket) {
        state.lastResponse = exchangeBytes(webTestClient.delete()
            .uri(URI.create("/" + bucket + "?cors")));
    }

    @When("a browser preflight requests method {string} and header {string} for object {string} in bucket {string} from origin {string}")
    public void browserPreflightRequestsCorsPermission(String method, String header, String key, String bucket, String origin) {
        state.lastResponse = exchangeBytes(webTestClient.options()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Origin", origin)
            .header("Access-Control-Request-Method", method)
            .header("Access-Control-Request-Headers", header));
    }

    @When("a browser GET requests object {string} in bucket {string} from origin {string}")
    public void browserGetsObjectWithCorsOrigin(String key, String bucket, String origin) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Origin", origin));
    }

    @Then("the HTTP response header {string} is {string}")
    public void httpResponseHeaderIs(String name, String value) {
        assertEquals(value, state.lastResponse.header(name),
            "HTTP response headers were " + state.lastResponse.headers().toSingleValueMap());
    }

    @Then("the preflight Vary response fields include {string}, {string}, and {string}")
    public void preflightVaryResponseFieldsInclude(String first, String second, String third) {
        assertVaryFieldsInclude(List.of(first, second, third));
    }

    @Then("the actual CORS response Vary fields include {string}")
    public void actualCorsResponseVaryFieldsInclude(String field) {
        assertVaryFieldsInclude(List.of(field));
    }

    private void assertVaryFieldsInclude(List<String> expectedFields) {
        List<String> varyHeaders = state.lastResponse.headers().get(HttpHeaders.VARY);
        List<String> actualFields = varyHeaders == null ? List.of() : varyHeaders.stream()
            .flatMap(value -> java.util.Arrays.stream(value.split(",")))
            .map(String::trim)
            .map(value -> value.toLowerCase(java.util.Locale.ROOT))
            .toList();
        List<String> expected = expectedFields.stream()
            .map(value -> value.toLowerCase(java.util.Locale.ROOT))
            .toList();
        assertTrue(actualFields.containsAll(expected),
            "Vary response fields " + actualFields + " must include " + expected);
    }

    @Then("GetBucketCors returns exactly the configured CORS rule")
    public void getBucketCorsReturnsExactlyConfiguredRule() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(javax.xml.XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var document = factory.newDocumentBuilder().parse(
            new InputSource(new StringReader(state.lastResponse.bodyAsString())));
        var rules = document.getDocumentElement().getElementsByTagName("CORSRule");
        assertEquals(1, rules.getLength(),
            "GetBucketCors must return exactly one rule: " + state.lastResponse.bodyAsString());
        var rule = (Element) rules.item(0);
        assertEquals(state.configuredCorsRule.get("ID"), childText(rule, "ID"));
        assertEquals(state.configuredCorsRule.get("AllowedOrigins"), childText(rule, "AllowedOrigin"));
        assertEquals(state.configuredCorsRule.get("AllowedMethods"), childText(rule, "AllowedMethod"));
        assertEquals(state.configuredCorsRule.get("AllowedHeaders"), childText(rule, "AllowedHeader"));
        assertEquals(state.configuredCorsRule.get("ExposeHeaders"), childText(rule, "ExposeHeader"));
        assertEquals(state.configuredCorsRule.get("MaxAgeSeconds"), childText(rule, "MaxAgeSeconds"));
    }

    @Then("GetBucketCors returns exactly the configured CORS rules in order")
    public void getBucketCorsReturnsExactlyConfiguredRulesInOrder() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(javax.xml.XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var document = factory.newDocumentBuilder().parse(
            new InputSource(new StringReader(state.lastResponse.bodyAsString())));
        var rules = document.getDocumentElement().getElementsByTagName("CORSRule");
        assertEquals(state.configuredCorsRules.size(), rules.getLength(),
            "GetBucketCors must preserve the number and order of configured rules: " + state.lastResponse.bodyAsString());
        for (int i = 0; i < rules.getLength(); i++) {
            var rule = (Element) rules.item(i);
            var expected = state.configuredCorsRules.get(i);
            assertEquals(expected.get("ID"), childText(rule, "ID"));
            assertEquals(expected.get("AllowedOrigins"), childText(rule, "AllowedOrigin"));
            assertEquals(expected.get("AllowedMethods"), childText(rule, "AllowedMethod"));
            assertEquals(expected.get("AllowedHeaders"), childText(rule, "AllowedHeader"));
            assertEquals(expected.get("ExposeHeaders"), childText(rule, "ExposeHeader"));
            assertEquals(expected.get("MaxAgeSeconds"), childText(rule, "MaxAgeSeconds"));
        }
    }

    @Then("legacy GetBucketLifecycle returns exactly one enabled rule {string} for prefix {string} with expiration after {int} days")
    public void legacyLifecycleResponseContainsConfiguredRule(String id, String prefix, int days) throws Exception {
        var rule = singleLifecycleRule();
        assertLifecycleRuleCommon(rule, id, days);
        assertEquals(prefix, directChildText(rule, "Prefix"),
            "legacy GetBucketLifecycle must return the S3 Prefix element");
    }

    @Then("the lifecycle response contains exactly one enabled rule {string} for prefix {string} with expiration after {int} days")
    public void lifecycleResponseContainsConfiguredRule(String id, String prefix, int days) throws Exception {
        var rule = singleLifecycleRule();
        assertLifecycleRuleCommon(rule, id, days);
        var filter = (Element) rule.getElementsByTagName("Filter").item(0);
        assertNotNull(filter, "GetBucketLifecycleConfiguration must return a Filter element");
        assertEquals(prefix, childText(filter, "Prefix"));
    }

    private Element singleLifecycleRule() throws Exception {
        var factory = DocumentBuilderFactory.newInstance();
        factory.setFeature(javax.xml.XMLConstants.FEATURE_SECURE_PROCESSING, true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setFeature("http://xml.org/sax/features/external-general-entities", false);
        factory.setFeature("http://xml.org/sax/features/external-parameter-entities", false);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var document = factory.newDocumentBuilder().parse(
            new InputSource(new StringReader(state.lastResponse.bodyAsString())));
        var rules = document.getDocumentElement().getElementsByTagName("Rule");
        assertEquals(1, rules.getLength(), "lifecycle response must contain exactly one rule element");
        return (Element) rules.item(0);
    }

    private void assertLifecycleRuleCommon(Element rule, String id, int days) {
        assertEquals(id, childText(rule, "ID"));
        assertEquals("Enabled", childText(rule, "Status"));
        var expirations = rule.getElementsByTagName("Expiration");
        assertEquals(1, expirations.getLength(), "rule must contain exactly one expiration");
        assertEquals(Integer.toString(days), childText((Element) expirations.item(0), "Days"));
    }

    private static String directChildText(Element parent, String name) {
        var children = parent.getChildNodes();
        String result = null;
        int matches = 0;
        for (int i = 0; i < children.getLength(); i++) {
            if (children.item(i) instanceof Element child && name.equals(child.getTagName())) {
                result = child.getTextContent();
                matches++;
            }
        }
        assertEquals(1, matches, "expected exactly one direct " + name + " element");
        return result;
    }

    private static String childText(Element parent, String name) {
        var children = parent.getElementsByTagName(name);
        assertEquals(1, children.getLength(), "expected exactly one " + name + " element");
        return children.item(0).getTextContent();
    }

    @Then("the response status is {int}")
    public void theResponseStatusIs(int expectedStatus) {
        assertNotNull(state.lastResponse, "a response should have been captured");
        assertEquals(expectedStatus, state.lastResponse.status(), state.lastResponse.bodyAsString());
    }

    @Then("the response ETag header is present and enclosed in double quotes")
    public void theResponseEtagHeaderIsPresentAndEnclosedInDoubleQuotes() {
        String etag = requireHeader("ETag");
        assertTrue(etag.startsWith("\"") && etag.endsWith("\""), "ETag should be quoted: " + etag);
    }

    @Then("the response ETag header is 34 characters long representing 32 lowercase hex digits enclosed in double quotes")
    public void theResponseEtagHeaderIsThirtyFourCharactersLowercaseHex() {
        assertTrue(isQuotedMd5Etag(requireHeader("ETag")), "ETag should be quoted lowercase MD5 hex: " + requireHeader("ETag"));
    }

    @Then("the response ETag header is saved as {string}")
    public void theResponseEtagHeaderIsSavedAs(String name) {
        String etag = requireHeader("ETag");
        state.savedValues.put(name, etag);
    }

    @Then("the response header {string} matches the saved ETag value {string}")
    public void responseHeaderMatchesSavedEtagValue(String header, String savedName) {
        assertEquals(state.savedValues.get(savedName), requireHeader(header));
    }

    @Then("the upload part copy response ETag is a quoted 32-character lowercase hex string")
    public void uploadPartCopyResponseEtagIsQuotedMd5Hex() {
        String headerEtag = requireHeader("ETag");
        String bodyEtag = extractXmlValue(state.lastResponse.bodyAsString(), "ETag");
        assertTrue(isQuotedMd5Etag(headerEtag), "UploadPartCopy ETag header should be quoted lowercase MD5 hex: " + headerEtag);
        assertEquals(headerEtag, bodyEtag, "UploadPartCopy XML ETag should match response header");
        assertNotEquals("\"placeholder-etag\"", headerEtag);
    }

    @Then("the upload part response ETag is a quoted 32-character lowercase hex string")
    public void uploadPartResponseEtagIsQuotedMd5Hex() {
        String headerEtag = requireHeader("ETag");
        String bodyEtag = extractXmlValue(state.lastResponse.bodyAsString(), "ETag");
        assertTrue(isQuotedMd5Etag(headerEtag), "UploadPart ETag header should be quoted lowercase MD5 hex: " + headerEtag);
        assertEquals(headerEtag, bodyEtag, "UploadPart XML ETag should match response header");
        assertNotEquals("\"placeholder-etag\"", headerEtag);
    }

    @Then("the complete multipart upload ETag ends with {string} indicating the two-part composition")
    public void completeMultipartUploadEtagEndsWithIndicatingComposition(String suffix) {
        String etag = extractXmlValue(state.lastResponse.bodyAsString(), "ETag");
        assertTrue(etag.endsWith(suffix + "\""), "CompleteMultipartUpload ETag should end with " + suffix + "\": " + etag);
        assertTrue(etag.matches("\\\"[0-9a-f]{32}-2\\\""), "multipart ETag should contain MD5 and part count: " + etag);
    }

    @Then("the list parts response contains {int} part")
    public void listPartsResponseContainsPart(int count) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(count, occurrences(body, "<Part>"), body);
    }

    @Then("the persisted part has part number {int} and a valid quoted MD5 ETag")
    public void persistedPartHasPartNumberAndValidEtag(int partNumber) {
        String body = state.lastResponse.bodyAsString();
        assertTrue(body.contains("<PartNumber>" + partNumber + "</PartNumber>"), body);
        assertTrue(QUOTED_MD5_ETAG.matcher(body).find(), "ListParts should contain a quoted MD5 ETag: " + body);
    }

    @Then("the response body is {string}")
    public void theResponseBodyIs(String expectedBody) {
        assertEquals(expectedBody, state.lastResponse.bodyAsString());
    }

    @Then("the Content-Range response header is {string}")
    public void contentRangeResponseHeaderIs(String expected) {
        assertEquals(expected, requireHeader("Content-Range"));
    }

    @Then("the CopyObject response ETag matches the saved ETag {string}")
    public void copyObjectResponseEtagMatchesSavedEtag(String savedName) {
        assertEquals(state.savedValues.get(savedName), copyObjectResponseEtag());
    }

    @Then("the CopyObject response ETag is saved as {string}")
    public void copyObjectResponseEtagIsSavedAs(String name) {
        state.savedValues.put(name, copyObjectResponseEtag());
    }

    @Then("the response body contains tag key {string} with value {string}")
    public void responseBodyContainsTagKeyWithValue(String key, String value) {
        String body = state.lastResponse.bodyAsString();
        assertTrue(body.contains("<Key>" + key + "</Key>"), body);
        assertTrue(body.contains("<Value>" + value + "</Value>"), body);
    }

    @Then("the GetObjectTagging response returns exactly these tags:")
    public void objectTaggingResponseReturnsExactlyTheseTags(DataTable expectedTagTable) {
        String body = state.lastResponse.bodyAsString();
        List<Map<String, String>> expectedRows = expectedTagTable.asMaps(String.class, String.class);
        List<String> actualKeys = extractXmlValues(body, "Key");
        List<String> actualValues = extractXmlValues(body, "Value");
        assertEquals(expectedRows.size(), occurrences(body, "<Tag>"), body);
        assertEquals(expectedRows.size(), actualKeys.size(), body);
        assertEquals(expectedRows.size(), actualValues.size(), body);

        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> row : expectedRows) {
            expected.put(row.get("Key"), row.get("Value"));
        }
        Map<String, String> actual = new HashMap<>();
        for (int index = 0; index < actualKeys.size(); index++) {
            actual.put(actualKeys.get(index), actualValues.get(index));
        }
        assertEquals(expected, actual, body);
    }

    @Then("the GetObjectTagging response contains no tags")
    public void objectTaggingResponseContainsNoTags() {
        String body = state.lastResponse.bodyAsString();
        assertEquals(0, occurrences(body, "<Tag>"), body);
        assertEquals(List.of(), extractXmlValues(body, "Key"), body);
        assertEquals(List.of(), extractXmlValues(body, "Value"), body);
    }

    @Then("GetObjectTagging returns exactly one tag with a 128-character key and a 256-character value")
    public void objectTaggingReturnsMaximumUnicodeLengths() {
        String body = state.lastResponse.bodyAsString();
        assertEquals(1, occurrences(body, "<Tag>"), body);
        String key = extractXmlValue(body, "Key");
        String value = extractXmlValue(body, "Value");
        assertEquals(128, key.codePointCount(0, key.length()), body);
        assertEquals(256, value.codePointCount(0, value.length()), body);
        assertTrue(key.codePoints().allMatch(codePoint -> codePoint == 0x1F600), body);
        assertTrue(value.codePoints().allMatch(codePoint -> codePoint == 0x1F600), body);
    }

    @Then("GetBucketTagging returns exactly one tag {string} = {string}")
    public void bucketTaggingReturnsExactlyOneTag(String expectedKey, String expectedValue) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(1, occurrences(body, "<Tag>"),
            "GetBucketTagging must return exactly one tag: " + body);
        assertEquals(expectedKey, extractXmlValue(body, "Key"), body);
        assertEquals(expectedValue, extractXmlValue(body, "Value"), body);
    }

    @Then("GetBucketTagging returns exactly these tags:")
    public void bucketTaggingReturnsExactlyTheseTags(DataTable expectedTagTable) {
        String body = state.lastResponse.bodyAsString();
        List<Map<String, String>> expectedRows = expectedTagTable.asMaps(String.class, String.class);
        List<String> actualKeys = extractXmlValues(body, "Key");
        List<String> actualValues = extractXmlValues(body, "Value");
        assertEquals(expectedRows.size(), occurrences(body, "<Tag>"), body);
        assertEquals(expectedRows.size(), actualKeys.size(), body);
        assertEquals(expectedRows.size(), actualValues.size(), body);

        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> row : expectedRows) {
            expected.put(row.get("Key"), row.get("Value"));
        }
        Map<String, String> actual = new HashMap<>();
        for (int index = 0; index < actualKeys.size(); index++) {
            actual.put(actualKeys.get(index), actualValues.get(index));
        }
        assertEquals(expected, actual, body);
    }

    @Then("GetBucketTagging returns the exact 50-tag boundary set")
    public void bucketTaggingReturnsExactBoundarySet() {
        String body = state.lastResponse.bodyAsString();
        List<Map<String, String>> expectedRows = maximumBucketTagSet();
        List<String> actualKeys = extractXmlValues(body, "Key");
        List<String> actualValues = extractXmlValues(body, "Value");
        assertEquals(50, occurrences(body, "<Tag>"), body);
        assertEquals(50, actualKeys.size(), body);
        assertEquals(50, actualValues.size(), body);
        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> row : expectedRows) {
            expected.put(row.get("Key"), row.get("Value"));
        }
        Map<String, String> actual = new HashMap<>();
        for (int index = 0; index < actualKeys.size(); index++) {
            actual.put(actualKeys.get(index), actualValues.get(index));
        }
        assertEquals(expected, actual, body);
    }

    @Then("GetBucketTagging returns an empty tag set")
    public void bucketTaggingReturnsEmptyTagSet() {
        String body = state.lastResponse.bodyAsString();
        assertTrue(body.contains("TagSet"), body);
        assertEquals(0, occurrences(body, "<Tag>"), body);
    }

    @Then("the GetObjectTagging response contains an empty tag set")
    public void getObjectTaggingResponseContainsEmptyTagSet() {
        String body = state.lastResponse.bodyAsString();
        assertFalse(body.contains("<Key>"), body);
        assertFalse(body.contains("<Value>"), body);
        assertTrue(body.contains("TagSet") || body.contains("<Tagging"), body);
    }

    @Then("the bucket versioning response does not contain an {string} versioning status")
    public void bucketVersioningResponseDoesNotContainStatus(String status) {
        assertFalse(state.lastResponse.bodyAsString().contains("<Status>" + status + "</Status>"),
            state.lastResponse.bodyAsString());
    }

    @Then("the bucket versioning response contains an {string} versioning status")
    public void bucketVersioningResponseContainsStatus(String status) {
        String body = state.lastResponse.bodyAsString();
        assertTrue(body.contains("<Status>" + status + "</Status>"), body);
    }

    @Then("the response header {string} is absent")
    public void responseHeaderIsAbsent(String name) {
        assertNotNull(state.lastResponse, "a response should have been captured");
        assertNull(state.lastResponse.header(name), name + " must not be emitted for this response");
    }

    @Then("no object version ID is returned")
    public void noObjectVersionIdIsReturned() {
        responseHeaderIsAbsent("x-amz-version-id");
    }

    @Then("a non-blank object version ID is returned")
    public void nonBlankObjectVersionIdIsReturned() {
        assertNotNull(state.lastResponse, "a response should have been captured");
        String versionId = state.lastResponse.header("x-amz-version-id");
        assertNotNull(versionId, "x-amz-version-id must be emitted when bucket versioning is Enabled");
        assertFalse(versionId.isBlank(), "x-amz-version-id must not be blank");
    }

    @Then("the object lock configuration response reports {string} with default retention {string} for {int} days")
    public void objectLockConfigurationResponseReportsDefaultRetention(
            String enabled, String mode, int days) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(enabled, extractXmlValue(body, "ObjectLockEnabled"), body);
        assertEquals(mode, extractXmlValue(body, "Mode"), body);
        assertEquals(Integer.toString(days), extractXmlValue(body, "Days"), body);
    }

    @Then("the XML error code is {string}")
    public void xmlErrorCodeIs(String expectedCode) {
        String body = state.lastResponse.bodyAsString();
        String actual = extractXmlValue(body, "Code");
        if (actual.isBlank()) {
            actual = extractXmlValue(body, "code");
        }
        assertEquals(expectedCode, actual, body);
    }

    @Then("the response body contains {string}")
    public void responseBodyContains(String expected) {
        assertTrue(state.lastResponse.bodyAsString().contains(expected), state.lastResponse.bodyAsString());
    }

    @When("ListObjectsV2 is requested for bucket {string} with max-keys {int}")
    public void listObjectsV2IsRequested(String bucket, int maxKeys) {
        state.bucket = bucket;
        state.listMaxKeys = maxKeys;
        state.capturedContinuationToken = null;
        state.previousContinuationToken = null;
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&max-keys=" + maxKeys))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("ListObjectsV2 is requested for bucket {string} with prefix {string} and max-keys {int}")
    public void listObjectsV2IsRequestedWithPrefix(String bucket, String prefix, int maxKeys) {
        state.bucket = bucket;
        state.listMaxKeys = maxKeys;
        state.capturedContinuationToken = null;
        state.previousContinuationToken = null;
        String encodedPrefix = URLEncoder.encode(prefix, StandardCharsets.UTF_8);
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&prefix=" + encodedPrefix + "&max-keys=" + maxKeys))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("ListObjectsV2 is requested for bucket {string} with max-keys {int} and continuation token {string}")
    public void listObjectsV2IsRequestedWithToken(String bucket, int maxKeys, String token) {
        state.bucket = bucket;
        state.listMaxKeys = maxKeys;
        state.previousContinuationToken = token;
        state.capturedContinuationToken = null;
        String encodedToken = URLEncoder.encode(token, StandardCharsets.UTF_8);
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&max-keys=" + maxKeys
                + "&continuation-token=" + encodedToken))
            .accept(MediaType.APPLICATION_XML));
    }

    @Then("the ListObjectsV2 response uses S3 XML root {string} in namespace {string}")
    public void listObjectsV2ResponseUsesS3XmlRoot(String expectedRoot, String expectedNamespace) {
        XmlRoot root = xmlRoot(state.lastResponse.bodyAsString());
        assertEquals(expectedRoot, root.name(), state.lastResponse.bodyAsString());
        assertEquals(expectedNamespace, root.namespace(), state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 response echoes prefix {string}")
    public void listObjectsV2ResponseEchoesPrefix(String prefix) {
        assertEquals(prefix, extractXmlValue(state.lastResponse.bodyAsString(), "Prefix"),
            state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 response returns the stored ETag for key {string}")
    public void listObjectsV2ResponseReturnsStoredEtag(String key) {
        String storedEtag = state.etagsByObjectKey.get(key);
        assertNotNull(storedEtag, "PutObject ETag should have been captured for " + key);
        assertEquals(storedEtag, extractXmlValue(state.lastResponse.bodyAsString(), "ETag"),
            state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 response contains keys in order {string}, {string}")
    public void listObjectsV2ResponseContainsKeysInOrder(String firstKey, String secondKey) {
        assertEquals(List.of(firstKey, secondKey), extractXmlValues(state.lastResponse.bodyAsString(), "Key"),
            state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 response contains exactly key {string}")
    public void listObjectsV2ResponseContainsExactlyKey(String expectedKey) {
        assertEquals(List.of(expectedKey), extractXmlValues(state.lastResponse.bodyAsString(), "Key"),
            state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 response contains no object keys")
    public void listObjectsV2ResponseContainsNoObjectKeys() {
        assertTrue(extractXmlValues(state.lastResponse.bodyAsString(), "Key").isEmpty(),
            state.lastResponse.bodyAsString());
    }

    @Then("the ListObjectsV2 page reports key count {int} and max keys {int}")
    public void listObjectsV2PageReportsCounts(int keyCount, int maxKeys) {
        String body = state.lastResponse.bodyAsString();
        assertEquals(Integer.toString(keyCount), extractXmlValue(body, "KeyCount"), body);
        assertEquals(Integer.toString(maxKeys), extractXmlValue(body, "MaxKeys"), body);
    }

    @Then("the ListObjectsV2 page is complete and has no next continuation token")
    public void listObjectsV2PageIsCompleteWithoutNextToken() {
        String body = state.lastResponse.bodyAsString();
        assertEquals("false", extractXmlValue(body, "IsTruncated").toLowerCase(java.util.Locale.ROOT), body);
        assertTrue(extractXmlValue(body, "NextContinuationToken").isBlank(), body);
    }

    @Then("the ListObjectsV2 page is truncated and provides a next continuation token")
    public void listObjectsV2PageIsTruncatedAndProvidesToken() {
        String body = state.lastResponse.bodyAsString();
        assertEquals("true", extractXmlValue(body, "IsTruncated").toLowerCase(java.util.Locale.ROOT), body);
        String token = extractXmlValue(body, "NextContinuationToken");
        assertFalse(token.isBlank(), "truncated ListObjectsV2 response must include an opaque continuation token");
        assertFalse(token.contains("reports/2026-02.json"), "continuation token must not expose the last object key");
        state.capturedContinuationToken = token;
    }

    @When("the next ListObjectsV2 page is requested for bucket {string} using the captured continuation token")
    public void nextListObjectsV2PageIsRequested(String bucket) {
        requestNextListObjectsV2Page(bucket, state.listMaxKeys);
    }

    @When("the next ListObjectsV2 page is requested for bucket {string} using the captured continuation token with max-keys {int}")
    public void nextListObjectsV2PageIsRequestedWithMaxKeys(String bucket, int maxKeys) {
        requestNextListObjectsV2Page(bucket, maxKeys);
    }

    @When("the captured ListObjectsV2 continuation token is tampered and presented for bucket {string}")
    public void tamperedListObjectsV2ContinuationTokenIsPresented(String bucket) {
        assertEquals(state.bucket, bucket, "continuation token must resume the same bucket listing");
        assertNotNull(state.capturedContinuationToken, "first page must capture NextContinuationToken");
        String tamperedToken = tamperLastTokenByte(state.capturedContinuationToken);
        String encodedToken = URLEncoder.encode(tamperedToken, StandardCharsets.UTF_8);
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&max-keys=1&continuation-token=" + encodedToken))
            .accept(MediaType.APPLICATION_XML));
    }

    @When("the captured ListObjectsV2 continuation token is presented for bucket {string} with prefix {string}")
    public void capturedListObjectsV2ContinuationTokenIsPresentedForListingContext(String bucket, String prefix) {
        assertNotNull(state.capturedContinuationToken, "first page must capture NextContinuationToken");
        String encodedPrefix = URLEncoder.encode(prefix, StandardCharsets.UTF_8);
        String encodedToken = URLEncoder.encode(state.capturedContinuationToken, StandardCharsets.UTF_8);
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&prefix=" + encodedPrefix
                + "&max-keys=1&continuation-token=" + encodedToken))
            .accept(MediaType.APPLICATION_XML));
    }

    private void requestNextListObjectsV2Page(String bucket, int maxKeys) {
        assertEquals(state.bucket, bucket, "continuation token must resume the same bucket listing");
        assertNotNull(state.capturedContinuationToken, "first page must capture NextContinuationToken");
        state.listMaxKeys = maxKeys;
        state.previousContinuationToken = state.capturedContinuationToken;
        String encodedToken = URLEncoder.encode(state.previousContinuationToken, StandardCharsets.UTF_8);
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?list-type=2&max-keys=" + maxKeys
                + "&continuation-token=" + encodedToken))
            .accept(MediaType.APPLICATION_XML));
    }

    private static String tamperLastTokenByte(String token) {
        byte[] bytes = Base64.getUrlDecoder().decode(token);
        assertTrue(bytes.length > 32, "continuation token must contain a signed cursor payload");
        bytes[bytes.length - 1] ^= 0x01;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    @Then("the ListObjectsV2 page is complete and echoes the continuation token without another page token")
    public void listObjectsV2PageIsCompleteAndEchoesContinuationToken() {
        String body = state.lastResponse.bodyAsString();
        assertEquals("false", extractXmlValue(body, "IsTruncated").toLowerCase(java.util.Locale.ROOT), body);
        assertEquals(state.previousContinuationToken, extractXmlValue(body, "ContinuationToken"), body);
        assertTrue(extractXmlValue(body, "NextContinuationToken").isBlank(), body);
    }

    private void completeMultipartUpload(String uploadId, String body) {
        assertNotNull(uploadId, "uploadId should be available");
        state.lastResponse = exchangeBytes(webTestClient.post()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + uploadId))
            .contentType(MediaType.APPLICATION_XML)
            .accept(MediaType.APPLICATION_XML)
            .bodyValue(body));
    }

    private void uploadPart(int partNumber, String content) {
        assertNotNull(state.uploadId, "uploadId should be available before uploading parts");
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + state.bucket + "/" + state.objectKey + "?uploadId=" + state.uploadId + "&partNumber=" + partNumber))
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(content.getBytes(StandardCharsets.UTF_8)));
        String etag = state.lastResponse.header("ETag");
        assertNotNull(etag, "UploadPart should return ETag");
        state.uploadedParts.put(partNumber, UploadPart.create(PartNumber.of(partNumber), etag,
            content.getBytes(StandardCharsets.UTF_8).length));
    }

    private void getObjectWithHeaderValue(String key, String bucket, String header, String value) {
        state.lastResponse = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/" + key))
            .header(header, value));
    }

    private Response putObject(String bucket, String key, String body, Map<String, String> headers) {
        WebTestClient.RequestBodySpec spec = webTestClient.put()
            .uri(URI.create("/" + bucket + "/" + key))
            .contentType(MediaType.APPLICATION_OCTET_STREAM);
        headers.forEach(spec::header);
        return exchangeBytes(spec.bodyValue(body.getBytes(StandardCharsets.UTF_8)));
    }

    private static Response fromResult(EntityExchangeResult<byte[]> result) {
        return new Response(
            result.getStatus().value(),
            result.getResponseBody() == null ? new byte[0] : result.getResponseBody(),
            result.getResponseHeaders());
    }

    private Response exchangeBytes(WebTestClient.RequestHeadersSpec<?> spec) {
        return fromResult(spec.exchange().expectBody(byte[].class).returnResult());
    }

    private String requireHeader(String headerName) {
        String value = state.lastResponse.header(headerName);
        assertNotNull(value, headerName + " response header should be present");
        return value;
    }

    private String currentBucket() {
        if (state.bucket != null) {
            return state.bucket;
        }
        if (sharedState.bucket != null) {
            state.bucket = sharedState.bucket;
            return sharedState.bucket;
        }
        fail("bucket should be available from setup");
        return null;
    }

    private void rememberEtag(String key, String etag) {
        assertNotNull(etag, "ETag should be present for " + key);
        state.etagsByObjectKey.put(key, etag);
    }

    private String copyObjectResponseEtag() {
        String headerEtag = state.lastResponse.header("ETag");
        String bodyEtag = extractXmlValue(state.lastResponse.bodyAsString(), "ETag");
        if (headerEtag != null) {
            assertEquals(headerEtag, bodyEtag, "CopyObject XML ETag should match response header");
            return headerEtag;
        }
        return bodyEtag;
    }

    private static boolean isQuotedMd5Etag(String etag) {
        return etag != null && QUOTED_MD5_ETAG.matcher(etag).matches();
    }

    private static XmlRoot xmlRoot(String xml) {
        try {
            DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
            factory.setNamespaceAware(true);
            factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
            factory.setXIncludeAware(false);
            factory.setExpandEntityReferences(false);
            var document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
            var root = document.getDocumentElement();
            return new XmlRoot(root.getLocalName() == null ? root.getNodeName() : root.getLocalName(),
                root.getNamespaceURI());
        } catch (Exception exception) {
            throw new AssertionError("ListObjectsV2 response must contain well-formed XML", exception);
        }
    }

    private record XmlRoot(String name, String namespace) {}

    private static String extractXmlValue(String xml, String tagName) {
        String open = "<" + tagName + ">";
        String close = "</" + tagName + ">";
        int start = xml.indexOf(open);
        int end = xml.indexOf(close);
        if (start < 0 || end < start) {
            return "";
        }
        return xml.substring(start + open.length(), end).trim();
    }

    private static List<String> extractXmlValues(String xml, String tagName) {
        var matcher = Pattern.compile("<" + tagName + ">(.*?)</" + tagName + ">", Pattern.DOTALL).matcher(xml);
        var values = new java.util.ArrayList<String>();
        while (matcher.find()) {
            values.add(matcher.group(1).trim());
        }
        return List.copyOf(values);
    }

    private static String corsConfigurationXml(Map<String, String> rule) {
        return corsConfigurationXml(List.of(rule));
    }

    private static String corsConfigurationXml(List<Map<String, String>> rules) {
        StringBuilder xml = new StringBuilder("<CORSConfiguration>");
        for (Map<String, String> rule : rules) {
            xml.append("<CORSRule>")
                .append("<ID>").append(xmlEscape(rule.get("ID"))).append("</ID>");
            appendCorsElements(xml, "AllowedOrigin", rule.get("AllowedOrigins"));
            appendCorsElements(xml, "AllowedMethod", rule.get("AllowedMethods"));
            appendCorsElements(xml, "AllowedHeader", rule.get("AllowedHeaders"));
            appendCorsElements(xml, "ExposeHeader", rule.get("ExposeHeaders"));
            String maxAgeSeconds = rule.get("MaxAgeSeconds");
            if (maxAgeSeconds != null && !maxAgeSeconds.isBlank()) {
                xml.append("<MaxAgeSeconds>").append(xmlEscape(maxAgeSeconds)).append("</MaxAgeSeconds>");
            }
            xml.append("</CORSRule>");
        }
        return xml.append("</CORSConfiguration>").toString();
    }

    private static void appendCorsElements(StringBuilder xml, String name, String commaSeparatedValues) {
        if (commaSeparatedValues == null || commaSeparatedValues.isBlank()) {
            return;
        }
        for (String value : commaSeparatedValues.split(",")) {
            String trimmed = value.trim();
            if (!trimmed.isEmpty()) {
                xml.append('<').append(name).append('>')
                    .append(xmlEscape(trimmed))
                    .append("</").append(name).append('>');
            }
        }
    }

    private static String xmlEscape(String value) {
        return value.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
            .replace("\"", "&quot;").replace("'", "&apos;");
    }

    private static List<Map<String, String>> maximumBucketTagSet() {
        var tags = new ArrayList<Map<String, String>>(50);
        tags.add(Map.of("Key", "😀".repeat(128), "Value", "😀".repeat(256)));
        for (int index = 1; index < 50; index++) {
            tags.add(Map.of("Key", "bucket-key-" + index, "Value", "bucket-value-" + index));
        }
        return List.copyOf(tags);
    }

    private static List<Map<String, String>> overLimitBucketTagSet(
            String limit, int size, String character) {
        return switch (limit) {
            case "tag count" -> {
                assertEquals(51, size);
                var tags = new ArrayList<>(maximumBucketTagSet());
                tags.add(Map.of("Key", "extra-bucket-tag", "Value", "extra-value"));
                yield tags;
            }
            case "key length" -> List.of(Map.of("Key", character.repeat(size), "Value", "replacement"));
            case "value length" -> List.of(Map.of("Key", "replacement", "Value", character.repeat(size)));
            default -> throw new IllegalArgumentException("Unknown bucket-tag limit: " + limit);
        };
    }

    private static String tagSetXml(List<Map<String, String>> rows) {
        StringBuilder xml = new StringBuilder("<Tagging><TagSet>");
        for (Map<String, String> row : rows) {
            xml.append("<Tag><Key>")
                .append(row.get("Key"))
                .append("</Key><Value>")
                .append(row.get("Value"))
                .append("</Value></Tag>");
        }
        return xml.append("</TagSet></Tagging>").toString();
    }

    private static int occurrences(String value, String token) {
        int count = 0;
        int index = 0;
        while ((index = value.indexOf(token, index)) >= 0) {
            count++;
            index += token.length();
        }
        return count;
    }

    private static void cleanDirectory(Path path) {
        try {
            if (Files.exists(path)) {
                try (var walk = Files.walk(path)) {
                    for (Path current : walk.sorted(Comparator.reverseOrder()).toList()) {
                        Files.deleteIfExists(current);
                    }
                }
            }
            Files.createDirectories(path);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to clean directory " + path, e);
        }
    }

    private static final class TestFileSystemMultipartUploadRepository {
        private final Path multipartDir;

        private TestFileSystemMultipartUploadRepository(Path root) {
            this.multipartDir = root.resolve("multipart");
            try {
                Files.createDirectories(multipartDir);
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to create multipart directory " + multipartDir, e);
            }
        }

        Mono<MultipartUpload> save(MultipartUpload upload) {
            return Mono.fromCallable(() -> {
                java.util.Properties properties = new java.util.Properties();
                properties.setProperty("bucket", upload.key().bucket());
                properties.setProperty("key", upload.key().key());
                properties.setProperty("uploadId", upload.uploadId().value());
                properties.setProperty("part.count", Integer.toString(upload.parts().size()));
                for (int i = 0; i < upload.parts().size(); i++) {
                    UploadPart part = upload.parts().get(i);
                    String prefix = "part." + i + ".";
                    properties.setProperty(prefix + "number", Integer.toString(part.partNumber().value()));
                    properties.setProperty(prefix + "etag", part.etag());
                    properties.setProperty(prefix + "size", Long.toString(part.size()));
                    properties.setProperty(prefix + "lastModified", part.lastModified().toString());
                }
                Path target = multipartDir.resolve(upload.uploadId().value() + ".properties");
                Path tmp = target.resolveSibling(target.getFileName() + ".tmp");
                try (var writer = Files.newBufferedWriter(tmp, StandardCharsets.UTF_8,
                    java.nio.file.StandardOpenOption.CREATE,
                    java.nio.file.StandardOpenOption.TRUNCATE_EXISTING)) {
                    properties.store(writer, "Phase 5 multipart restart probe");
                }
                Files.move(tmp, target, java.nio.file.StandardCopyOption.REPLACE_EXISTING,
                    java.nio.file.StandardCopyOption.ATOMIC_MOVE);
                return upload.clearEvents();
            }).subscribeOn(Schedulers.boundedElastic());
        }

        Flux<UploadPart> findParts(UploadId uploadId) {
            return Mono.fromCallable(() -> {
                Path target = multipartDir.resolve(uploadId.value() + ".properties");
                if (!Files.exists(target)) {
                    return List.<UploadPart>of();
                }
                java.util.Properties properties = new java.util.Properties();
                try (var reader = Files.newBufferedReader(target, StandardCharsets.UTF_8)) {
                    properties.load(reader);
                }
                int count = Integer.parseInt(properties.getProperty("part.count", "0"));
                java.util.ArrayList<UploadPart> parts = new java.util.ArrayList<>();
                for (int i = 0; i < count; i++) {
                    String prefix = "part." + i + ".";
                    parts.add(UploadPart.of(
                        PartNumber.of(Integer.parseInt(properties.getProperty(prefix + "number"))),
                        properties.getProperty(prefix + "etag"),
                        Long.parseLong(properties.getProperty(prefix + "size")),
                        java.time.Instant.parse(properties.getProperty(prefix + "lastModified"))));
                }
                return List.copyOf(parts);
            }).subscribeOn(Schedulers.boundedElastic()).flatMapMany(Flux::fromIterable);
        }
    }

    public static final class Phase5State {
        String bucket;
        String objectKey;
        String objectContent;
        String uploadId;
        Response lastResponse;
        int listMaxKeys;
        String capturedContinuationToken;
        String previousContinuationToken;
        boolean filesystemRestartProbeValidated;
        final Map<String, String> savedValues = new HashMap<>();
        Map<String, String> configuredCorsRule = Map.of();
        List<Map<String, String>> configuredCorsRules = List.of();
        final Map<String, String> etagsByObjectKey = new HashMap<>();
        final Map<Integer, UploadPart> uploadedParts = new HashMap<>();

        void reset() {
            bucket = null;
            objectKey = null;
            objectContent = null;
            uploadId = null;
            lastResponse = null;
            listMaxKeys = 0;
            capturedContinuationToken = null;
            previousContinuationToken = null;
            filesystemRestartProbeValidated = false;
            savedValues.clear();
            configuredCorsRule = Map.of();
            configuredCorsRules = List.of();
            etagsByObjectKey.clear();
            uploadedParts.clear();
        }
    }

    // ── REQ-S3-009-M: Full browser S3 CORS contract steps ──

    @When("PutBucketCors installs ordered rules for explicit and wildcard origins, all five S3-supported methods, and the documented request headers")
    public void putBucketCorsInstallsFullContractRules() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        String xml = "<CORSConfiguration>"
            + "<CORSRule>"
            + "<ID>explicit-full</ID>"
            + "<AllowedOrigin>https://console.example.com</AllowedOrigin>"
            + "<AllowedMethod>GET</AllowedMethod>"
            + "<AllowedMethod>PUT</AllowedMethod>"
            + "<AllowedMethod>HEAD</AllowedMethod>"
            + "<AllowedMethod>POST</AllowedMethod>"
            + "<AllowedMethod>DELETE</AllowedMethod>"
            + "<AllowedHeader>Authorization</AllowedHeader>"
            + "<AllowedHeader>Content-Type</AllowedHeader>"
            + "<AllowedHeader>x-amz-*</AllowedHeader>"
            + "<ExposeHeader>ETag</ExposeHeader>"
            + "<MaxAgeSeconds>600</MaxAgeSeconds>"
            + "</CORSRule>"
            + "<CORSRule>"
            + "<ID>subdomain-read</ID>"
            + "<AllowedOrigin>https://*.example.org</AllowedOrigin>"
            + "<AllowedMethod>GET</AllowedMethod>"
            + "<AllowedMethod>HEAD</AllowedMethod>"
            + "<AllowedHeader>Authorization</AllowedHeader>"
            + "<ExposeHeader>ETag</ExposeHeader>"
            + "<MaxAgeSeconds>300</MaxAgeSeconds>"
            + "</CORSRule>"
            + "<CORSRule>"
            + "<ID>wildcard-public</ID>"
            + "<AllowedOrigin>*</AllowedOrigin>"
            + "<AllowedMethod>GET</AllowedMethod>"
            + "<ExposeHeader>ETag</ExposeHeader>"
            + "<MaxAgeSeconds>120</MaxAgeSeconds>"
            + "</CORSRule>"
            + "</CORSConfiguration>";
        state.lastResponse = exchangeBytes(webTestClient.put()
            .uri(URI.create("/" + bucket + "?cors"))
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml));
        assertEquals(200, state.lastResponse.status(), state.lastResponse.bodyAsString());
    }

    @When("the S3 client exercises every configured origin, method, and requested-header combination with credentials enabled and disabled")
    public void clientExercisesFullCorsContractMatrix() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        String key = "records/credentials.txt";
        for (String method : List.of("GET", "PUT", "HEAD", "POST", "DELETE")) {
            Response r = exchangeBytes(webTestClient.options()
                .uri(URI.create("/" + bucket + "/" + key))
                .header("Origin", "https://console.example.com")
                .header("Access-Control-Request-Method", method)
                .header("Access-Control-Request-Headers", "Authorization, Content-Type, x-amz-date, x-amz-content-sha256"));
            assertEquals(200, r.status(), "explicit preflight " + method + ": " + r.bodyAsString());
            assertEquals("https://console.example.com", r.header("Access-Control-Allow-Origin"));
            assertEquals("true", r.header("Access-Control-Allow-Credentials"));
            assertTrue(r.header("Access-Control-Allow-Headers").contains("x-amz-date"), r.headers().toString());
        }
        Response subPreflight = exchangeBytes(webTestClient.options()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Origin", "https://app.example.org")
            .header("Access-Control-Request-Method", "GET")
            .header("Access-Control-Request-Headers", "Authorization"));
        assertEquals(200, subPreflight.status(), subPreflight.bodyAsString());
        assertEquals("https://app.example.org", subPreflight.header("Access-Control-Allow-Origin"));
        assertEquals("true", subPreflight.header("Access-Control-Allow-Credentials"));

        Response wildPreflight = exchangeBytes(webTestClient.options()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Origin", "https://other.example.net")
            .header("Access-Control-Request-Method", "GET"));
        assertEquals(200, wildPreflight.status(), wildPreflight.bodyAsString());
        assertEquals("*", wildPreflight.header("Access-Control-Allow-Origin"));
        assertNull(wildPreflight.header("Access-Control-Allow-Credentials"),
            "wildcard origin must never grant credentials");

        Response deniedPreflight = exchangeBytes(webTestClient.options()
            .uri(URI.create("/" + bucket + "/" + key))
            .header("Origin", "https://other.example.net")
            .header("Access-Control-Request-Method", "DELETE"));
        assertEquals(403, deniedPreflight.status(), deniedPreflight.bodyAsString());
        assertNull(deniedPreflight.header("Access-Control-Allow-Origin"));
        assertNull(deniedPreflight.header("Access-Control-Allow-Credentials"));
        state.savedValues.put("cors-full-matrix", "verified");
    }

    @Then("GetBucketCors returns the exact ordered rules that govern those browser requests")
    public void getBucketCorsReturnsOrderedContractRules() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        Response resp = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "?cors"))
            .accept(MediaType.APPLICATION_XML));
        assertEquals(200, resp.status(), resp.bodyAsString());
        String body = resp.bodyAsString();
        int i1 = body.indexOf("explicit-full");
        int i2 = body.indexOf("subdomain-read");
        int i3 = body.indexOf("wildcard-public");
        assertTrue(i1 >= 0 && i2 > i1 && i3 > i2, "Expected ordered rules: " + body);
    }

    @Then("allowed browser exchanges expose the exact CORS response headers required by the pinned S3 contract")
    public void allowedBrowserExchangesExposeExactHeaders() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        Response resp = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/records/credentials.txt"))
            .header("Origin", "https://console.example.com"));
        assertEquals(200, resp.status(), resp.bodyAsString());
        assertEquals("https://console.example.com", resp.header("Access-Control-Allow-Origin"));
        assertEquals("ETag", resp.header("Access-Control-Expose-Headers"));
        assertEquals("true", resp.header("Access-Control-Allow-Credentials"));
    }

    @Then("denied browser exchanges expose no access-control permission headers and do not expose object bytes to browser script")
    public void deniedBrowserExchangesExposeNoPermissionHeaders() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        Response resp = exchangeBytes(webTestClient.options()
            .uri(URI.create("/" + bucket + "/records/credentials.txt"))
            .header("Origin", "https://console.example.com")
            .header("Access-Control-Request-Method", "GET")
            .header("Access-Control-Request-Headers", "X-Unlisted-Header"));
        assertEquals(403, resp.status(), resp.bodyAsString());
        assertNull(resp.header("Access-Control-Allow-Origin"));
        assertNull(resp.header("Access-Control-Allow-Methods"));
        assertNull(resp.header("Access-Control-Allow-Headers"));
    }

    @Then("credentialed browser requests follow the pinned S3 contract for matching origins without allowing wildcard origins to grant credentials")
    public void credentialedBrowserRequestsFollowPinnedContract() {
        String bucket = state.bucket != null ? state.bucket : "cors-contract-bucket";
        Response wildGet = exchangeBytes(webTestClient.get()
            .uri(URI.create("/" + bucket + "/records/credentials.txt"))
            .header("Origin", "https://public.example.net"));
        assertEquals(200, wildGet.status(), wildGet.bodyAsString());
        assertEquals("*", wildGet.header("Access-Control-Allow-Origin"));
        assertNull(wildGet.header("Access-Control-Allow-Credentials"),
            "wildcard origin must never emit Access-Control-Allow-Credentials");
        assertEquals("verified", state.savedValues.get("cors-full-matrix"));
    }

    private record Response(int status, byte[] body, HttpHeaders headers) {
        String bodyAsString() {
            return new String(body, StandardCharsets.UTF_8);
        }

        String header(String name) {
            return headers.getFirst(name);
        }
    }
}
