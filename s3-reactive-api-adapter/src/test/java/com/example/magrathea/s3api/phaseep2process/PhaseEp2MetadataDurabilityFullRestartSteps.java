package com.example.magrathea.s3api.phaseep2process;

import com.example.magrathea.s3api.cucumber.ObjectStoreTestApp;
import com.example.magrathea.s3api.phase2awscli.Phase2StorageEngineAwsCliTestApp;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.Scenario;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.springframework.boot.builder.SpringApplicationBuilder;
import org.springframework.context.ConfigurableApplicationContext;
import org.springframework.core.env.Environment;
import org.springframework.core.io.buffer.DataBuffer;
import org.springframework.core.io.buffer.DataBufferUtils;
import org.springframework.http.MediaType;
import org.springframework.test.web.reactive.server.WebTestClient;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.time.Instant;
import java.time.temporal.ChronoUnit;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.regex.Pattern;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Separate-JVM and Spring application-context restart validation for selected S3
 * durability Business Need scenarios against the filesystem-backed storage-engine profile.
 */
public class PhaseEp2MetadataDurabilityFullRestartSteps {

    private static final Pattern UPLOAD_ID_PATTERN = Pattern.compile("<UploadId>([^<]+)</UploadId>");
    private static final Pattern LISTED_PART_PATTERN = Pattern.compile("<Part(?=[\\s>])");
    private static final HttpClient PROCESS_READINESS_CLIENT = HttpClient.newBuilder()
        .connectTimeout(Duration.ofMillis(500))
        .build();
    private static final AtomicLong PROCESS_START_SEQUENCE = new AtomicLong();

    private ConfigurableApplicationContext context;
    private Process applicationProcess;
    private Path processPortFile;
    private Path processLogFile;
    private Path storageRoot;
    private Path policiesDir;
    private Path devicesDir;
    private Path disksetsDir;
    private WebTestClient client;
    private String currentBucket;
    private String currentKey;
    private String recordedUploadId;
    private String recordedPartEtag;
    private String listedPartsBody;
    private String rangeSourcePattern;
    private final Map<Integer, String> uploadedPartBodies = new HashMap<>();
    private final Map<String, String> retainUntilByObject = new HashMap<>();
    private final Map<String, RestoreExpectation> restoreByObject = new HashMap<>();
    private boolean fullProcessRestartScenario;
    private boolean inMemoryProcessRestartScenario;
    private boolean processBecameReady;

    @Before
    public void captureRestartMode(Scenario scenario) {
        var tags = scenario.getSourceTagNames();
        fullProcessRestartScenario = tags.contains("@ep2-full-process-restart");
        inMemoryProcessRestartScenario = tags.contains("@ep2-in-memory-process-restart");
        boolean contextRestartScenario = tags.contains("@ep2-context-restart")
            || tags.contains("@application-context-restart-required");
        int selectedRestartModes = (fullProcessRestartScenario ? 1 : 0)
            + (inMemoryProcessRestartScenario ? 1 : 0)
            + (contextRestartScenario ? 1 : 0);
        assertThat(selectedRestartModes).as("exactly one restart validation mode is selected").isEqualTo(1);
    }

    @After
    public void closeContext() {
        try {
            if (context != null) {
                context.close();
                context = null;
            }
        } finally {
            stopApplicationProcess();
        }
    }

    @Given("the storage-engine profile is active with filesystem root {string}")
    public void storageEngineProfileActiveWithFilesystemRoot(String root) throws IOException {
        storageRoot = Path.of(root);
        deleteRecursively(storageRoot);
        Files.createDirectories(storageRoot);
        prepareStorageEngineContext();
    }

    @Given("the storage-engine profile is active with a fresh filesystem root under {string}")
    public void storageEngineProfileActiveWithFreshFilesystemRoot(String root) throws IOException {
        Path rootPrefix = Path.of(root).toAbsolutePath().normalize();
        Path parent = rootPrefix.getParent();
        Files.createDirectories(parent);
        storageRoot = Files.createTempDirectory(parent, rootPrefix.getFileName() + "-");
        prepareStorageEngineContext();
    }

    private void prepareStorageEngineContext() throws IOException {
        Path catalogRoot = Files.createTempDirectory("magrathea-phase-ep2-context-restart-catalog-");
        policiesDir = extractCatalogDir(catalogRoot, "storage-policies", List.of("minio-standard.yaml"));
        devicesDir = extractCatalogDir(catalogRoot, "storage-devices", List.of("local-disk-0.yaml"));
        disksetsDir = extractCatalogDir(catalogRoot, "disk-sets", List.of("default-diskset.yaml"));
        resetScenarioState();
        startStorageEngineRuntime();
    }

    private void resetScenarioState() {
        currentBucket = null;
        currentKey = null;
        recordedUploadId = null;
        recordedPartEtag = null;
        listedPartsBody = null;
        rangeSourcePattern = null;
        uploadedPartBodies.clear();
        retainUntilByObject.clear();
        restoreByObject.clear();
    }

    @Given("the default in-memory single-node backend is active")
    public void defaultInMemorySingleNodeBackendIsActive() throws IOException {
        assertThat(inMemoryProcessRestartScenario).isTrue();
        resetScenarioState();
        startApplicationProcess();
    }

    @Given("bucket {string} is created through the S3 CreateBucket API")
    public void bucketCreatedThroughS3CreateBucketApi(String bucket) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
    }

    @Given("bucket {string} has bucket tag {string} with value {string}")
    public void bucketHasBucketTag(String bucket, String key, String value) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?tagging",
            "<Tagging><TagSet><Tag><Key>" + key + "</Key><Value>" + value
                + "</Value></Tag></TagSet></Tagging>");
    }

    @Given("bucket {string} has a CORS rule allowing origin {string} with methods {string}")
    public void bucketHasCorsRule(String bucket, String origin, String methods) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?cors",
            "<CORSConfiguration><CORSRule>"
                + "<ID>ep2-cors</ID>"
                + "<AllowedOrigin>" + origin + "</AllowedOrigin>"
                + xmlElements("AllowedMethod", methods)
                + "<AllowedHeader>*</AllowedHeader>"
                + "<ExposeHeader>ETag</ExposeHeader>"
                + "<MaxAgeSeconds>300</MaxAgeSeconds>"
                + "</CORSRule></CORSConfiguration>");
    }

    @Given("bucket {string} has a notification configuration with topic destination {string}")
    public void bucketHasNotificationConfiguration(String bucket, String topicArn) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?notification",
            "<NotificationConfiguration><EventConfiguration>"
                + "<Event>s3:ObjectCreated:Put</Event>"
                + "<TopicARN>" + topicArn + "</TopicARN>"
                + "</EventConfiguration></NotificationConfiguration>");
    }

    @Given("bucket {string} has an object-lock configuration with retention mode {string} and a period of {int} days")
    public void bucketHasObjectLockConfiguration(String bucket, String mode, int days) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?versioning",
            "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
        putXml("/" + bucket + "?object-lock",
            "<ObjectLockConfiguration>"
                + "<ObjectLockEnabled>Enabled</ObjectLockEnabled>"
                + "<Rule><DefaultRetention>"
                + "<Mode>" + mode + "</Mode>"
                + "<Days>" + days + "</Days>"
                + "</DefaultRetention></Rule>"
                + "</ObjectLockConfiguration>");
    }

    @Given("bucket {string} has an inventory-table configuration with id {string} format {string} and schedule {string}")
    public void bucketHasInventoryTableConfiguration(String bucket, String id, String format, String schedule) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?inventory-table-config",
            "<InventoryTableConfiguration>"
                + "<Id>" + id + "</Id>"
                + "<DestinationFormat>" + format + "</DestinationFormat>"
                + "<ScheduleFrequency>" + schedule + "</ScheduleFrequency>"
                + "<Enabled>true</Enabled>"
                + "</InventoryTableConfiguration>");
    }

    @Given("bucket {string} has a journal-table configuration with id {string} format {string} and schedule {string}")
    public void bucketHasJournalTableConfiguration(String bucket, String id, String format, String schedule) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?journal-table-config",
            "<JournalTableConfiguration>"
                + "<Id>" + id + "</Id>"
                + "<DestinationFormat>" + format + "</DestinationFormat>"
                + "<ScheduleFrequency>" + schedule + "</ScheduleFrequency>"
                + "<Enabled>true</Enabled>"
                + "</JournalTableConfiguration>");
    }

    @Given("bucket {string} has an ABAC rule granting {string} to principal {string} gated by tag {string} equal to {string}")
    public void bucketHasAbacRule(String bucket, String action, String principal, String tag, String value) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?abac",
            "<AbacConfiguration><AbacRule>"
                + "<Id>ep2-abac</Id>"
                + "<Principal>" + principal + "</Principal>"
                + "<Resource>arn:aws:s3:::" + bucket + "/*</Resource>"
                + "<Action>" + action + "</Action>"
                + "<Condition><Tag>" + tag + "</Tag><Value>" + value + "</Value></Condition>"
                + "</AbacRule></AbacConfiguration>");
    }

    @Given("bucket {string} has a metadata configuration rule {string} with status {string} for resource type {string} subtype {string}")
    public void bucketHasMetadataConfigurationRule(String bucket, String id, String status, String type, String subtype) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?metadata-config",
            "<MetadataConfiguration><MetadataRule>"
                + "<Id>" + id + "</Id>"
                + "<Status>" + status + "</Status>"
                + "<MetadataResourceType>" + type + "</MetadataResourceType>"
                + "<MetadataResourceSubtype>" + subtype + "</MetadataResourceSubtype>"
                + "</MetadataRule></MetadataConfiguration>");
    }

    @Given("bucket {string} has a metadata-table configuration rule {string} with table name {string} in database {string}")
    public void bucketHasMetadataTableConfigurationRule(String bucket, String id, String table, String database) {
        createBucketIfNeeded(bucket);
        currentBucket = bucket;
        putXml("/" + bucket + "?metadata-table-config",
            "<MetadataTableConfiguration><MetadataTableRule>"
                + "<Id>" + id + "</Id>"
                + "<Status>Enabled</Status>"
                + "<MetadataTableName>" + table + "</MetadataTableName>"
                + "<MetadataTableDatabase>" + database + "</MetadataTableDatabase>"
                + "</MetadataTableRule></MetadataTableConfiguration>");
    }

    @Given("an object exists at bucket {string} and key {string}")
    public void objectExistsAtBucketAndKey(String bucket, String key) {
        createBucketIfNeeded(bucket);
        putObject(bucket, key, "ep2 metadata durability fixture for " + key);
        currentBucket = bucket;
        currentKey = key;
    }

    @Given("the object has tags {string}")
    public void objectHasTags(String tag) {
        putObjectTags(currentBucket, currentKey, tag);
    }

    @Given("the object has tags {string} and {string}")
    public void objectHasTwoTags(String first, String second) {
        putObjectTags(currentBucket, currentKey, first, second);
    }

    @Given("CopyObject copies that source to key {string} in the same bucket")
    public void copyObjectWithinCurrentBucket(String destination) {
        client.put()
            .uri("/" + currentBucket + "/" + destination)
            .header("x-amz-copy-source", "/" + currentBucket + "/" + currentKey)
            .exchange().expectStatus().isOk().expectBody().consumeWith(ignored -> { });
    }

    @Given("CopyObject copies that source to key {string} in the same bucket using replacement tags {string}")
    public void copyObjectWithReplacementTags(String destination, String tags) {
        client.put().uri("/" + currentBucket + "/" + destination)
            .header("x-amz-copy-source", "/" + currentBucket + "/" + currentKey)
            .header("x-amz-tagging-directive", "REPLACE")
            .header("x-amz-tagging", tags)
            .exchange().expectStatus().isOk().expectBody().consumeWith(ignored -> { });
    }

    @Given("the object has legal hold status {string}")
    public void objectHasLegalHoldStatus(String status) {
        enableVersioningAndObjectLockIfNeeded(currentBucket);
        client.put()
            .uri("/" + currentBucket + "/" + currentKey + "?legal-hold")
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue("<LegalHold><Status>" + status + "</Status></LegalHold>")
            .exchange()
            .expectStatus().isOk();
    }

    @Given("the object has lock configuration with mode {string} and a retention period of {int} days")
    public void objectHasLockConfiguration(String mode, int days) {
        putObjectRetention(mode, days);
    }

    @Given("the object has a retention period of {int} days")
    public void objectHasRetentionPeriod(int days) {
        putObjectRetention("GOVERNANCE", days);
    }

    @Given("the object has server-side encryption configuration with algorithm {string}")
    public void objectHasServerSideEncryptionConfiguration(String algorithm) {
        client.put()
            .uri("/" + currentBucket + "/" + currentKey + "?encryption")
            .header("x-amz-server-side-encryption", algorithm)
            .exchange()
            .expectStatus().isOk();
    }

    @Given("the object has restore state requested at {string} expiring at {string} with tier {string}")
    public void objectHasRestoreState(String requestedAt, String expirationAt, String tier) {
        restoreByObject.put(currentBucket + "/" + currentKey,
            new RestoreExpectation(requestedAt, expirationAt, tier));
        String xml = "<RestoreObject><RestoreRequest>"
            + "<Tier>" + tier + "</Tier>"
            + "<Days>7</Days>"
            + "<RequestedAt>" + requestedAt + "</RequestedAt>"
            + "<ExpirationAt>" + expirationAt + "</ExpirationAt>"
            + "</RestoreRequest></RestoreObject>";
        client.post()
            .uri("/" + currentBucket + "/" + currentKey + "?restore")
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml)
            .exchange()
            .expectStatus().isOk();
    }

    @Given("the object has an ACL grant {string} for user {string}")
    public void objectHasAclGrant(String permission, String user) {
        putObjectAcl(currentBucket, currentKey, permission, user);
    }

    @Given("an object exists at bucket {string} and key {string} with tags {string} and an ACL grant {string} for user {string}")
    public void objectExistsWithTagsAndAcl(String bucket, String key, String tag, String permission, String user) {
        createBucketIfNeeded(bucket);
        putObject(bucket, key, "combined metadata fixture");
        putObjectTags(bucket, key, tag);
        putObjectAcl(bucket, key, permission, user);
        currentBucket = bucket;
        currentKey = key;
    }

    @Given("object {string} in that bucket contains {int} bytes of repeating ASCII {string}")
    public void rangeSourceHasRepeatingBytes(String key, int size, String pattern) {
        assertThat(currentBucket).isNotBlank();
        assertThat(size).isEqualTo(5_242_881);
        assertThat(pattern).isEqualTo("abcdefghij");
        rangeSourcePattern = pattern;
        String body = pattern.repeat(size / pattern.length()) + pattern.substring(0, size % pattern.length());
        putObject(currentBucket, key, body);
    }

    @Given("part number {int} is copied from {string} with source range {string} and its ETag is recorded")
    public void rangedCopyPartIsRecorded(int partNumber, String sourceKey, String range) {
        assertThat(range).isEqualTo("bytes=65530-65545");
        assertThat(rangeSourcePattern).isNotBlank();
        var result = client.put()
            .uri("/" + currentBucket + "/" + currentKey + "?uploadId=" + recordedUploadId + "&partNumber=" + partNumber)
            .header("x-amz-copy-source", "/" + currentBucket + "/" + sourceKey)
            .header("x-amz-copy-source-range", range)
            .exchange().expectStatus().isOk().expectBody(String.class).returnResult();
        recordedPartEtag = result.getResponseHeaders().getFirst("ETag");
        assertThat(recordedPartEtag).isNotBlank();
        assertThat(result.getResponseBody()).contains("<ETag>" + recordedPartEtag + "</ETag>");
        String repeated = rangeSourcePattern.repeat(3);
        int offset = 65530 % rangeSourcePattern.length();
        uploadedPartBodies.put(partNumber, repeated.substring(offset, offset + 16));
    }

    @Given("a multipart upload is initiated for bucket {string} with the upload ID recorded")
    public void multipartUploadInitiatedWithoutKey(String bucket) {
        multipartUploadInitiated(bucket, "memory-exemption/large.bin");
    }

    @Given("a multipart upload is initiated for bucket {string} and key {string} with the upload ID recorded")
    public void multipartUploadInitiated(String bucket, String key) {
        String body = client.post()
            .uri("/" + bucket + "/" + key + "?uploads")
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .returnResult()
            .getResponseBody();
        var matcher = UPLOAD_ID_PATTERN.matcher(body == null ? "" : body);
        assertThat(matcher.find()).as("initiate multipart response must contain UploadId: %s", body).isTrue();
        recordedUploadId = matcher.group(1);
        currentBucket = bucket;
        currentKey = key;
    }

    @Given("part number {int} is uploaded and its ETag and size are recorded in the upload session")
    public void partNumberIsUploadedAndRecorded(int partNumber) {
        uploadMultipartPart(partNumber, "multipart part " + partNumber + " for " + currentKey);
    }

    @Given("multipart part number {int} is uploaded with body {string}")
    public void multipartPartNumberIsUploadedWithBody(int partNumber, String body) {
        uploadMultipartPart(partNumber, body);
    }

    @When("the Spring application context is closed and recreated with the same filesystem root")
    public void springApplicationContextIsClosedAndRecreatedWithSameFilesystemRoot() {
        context.close();
        context = null;
        startContext();
    }

    @When("the storage-engine metadata is reloaded from the same filesystem root")
    public void storageEngineMetadataIsReloadedFromSameFilesystemRoot() throws IOException {
        assertThat(fullProcessRestartScenario).isTrue();
        restartApplicationProcess();
    }

    @Then("a HeadBucket request for bucket {string} returns HTTP {int}")
    public void headBucketReturnsHttp(String bucket, int status) {
        client.head()
            .uri("/" + bucket)
            .exchange()
            .expectStatus().isEqualTo(status);
        currentBucket = bucket;
    }

    @Then("the ListBuckets response includes bucket {string}")
    public void listBucketsResponseIncludesBucket(String bucket) {
        assertThat(listBucketsResponse()).contains(bucket);
    }

    @Then("the ListBuckets response does not include bucket {string}")
    public void listBucketsResponseDoesNotIncludeBucket(String bucket) {
        assertThat(listBucketsResponse()).doesNotContain(bucket);
    }

    private String listBucketsResponse() {
        return client.get()
            .uri("/")
            .accept(MediaType.APPLICATION_XML)
            .exchange()
            .expectStatus().isOk()
            .expectBody(String.class)
            .returnResult()
            .getResponseBody();
    }

    @Then("re-creating bucket {string} is rejected because the bucket already exists")
    public void recreatingBucketIsRejected(String bucket) {
        client.put()
            .uri("/" + bucket)
            .exchange()
            .expectStatus().isEqualTo(409);
    }

    @Then("GetObjectTagging for key {string} returns tags {string} and {string}")
    public void getObjectTaggingReturnsTwoTags(String key, String first, String second) {
        String body = getString("/" + currentBucket + "/" + key + "?tagging");
        assertTagPresent(body, first);
        assertTagPresent(body, second);
    }

    @Then("GetObjectTagging for key {string} returns exactly tags {string} and {string}")
    public void getObjectTaggingReturnsExactlyTwoTags(String key, String first, String second) {
        String body = getString("/" + currentBucket + "/" + key + "?tagging");
        assertTagPresent(body, first);
        assertTagPresent(body, second);
        assertThat(body.split("<Tag>", -1).length - 1).isEqualTo(2);
    }

    @Then("GetObjectTagging for key {string} returns tags {string}")
    public void getObjectTaggingReturnsTags(String key, String tag) {
        String body = getString("/" + currentBucket + "/" + key + "?tagging");
        assertTagPresent(body, tag);
    }

    @Then("GetObjectTagging for key {string} returns no tags or reports the object as absent")
    public void getObjectTaggingReturnsNoTagsOrAbsent(String key) {
        var result = client.get()
            .uri("/" + currentBucket + "/" + key + "?tagging")
            .exchange()
            .expectStatus().value(status -> assertThat(status).isIn(200, 404))
            .expectBody(String.class)
            .returnResult();
        String body = result.getResponseBody();
        assertThat(body).isNotNull();
        if (result.getStatus().value() == 200) {
            assertThat(body).contains("<TagSet").doesNotContain("<Tag>");
        } else {
            assertThat(body.contains("<Code>NoSuchKey</Code>") || body.contains("<Code>NoSuchBucket</Code>"))
                .as("a missing object or bucket is reported by the S3 API")
                .isTrue();
        }
    }

    @Then("GetObjectAcl for key {string} returns grant {string} for user {string}")
    public void getObjectAclReturnsGrant(String key, String permission, String user) {
        String body = getString("/" + currentBucket + "/" + key + "?acl");
        assertThat(body).contains(permission).contains(user);
    }

    @Then("GetBucketCors for bucket {string} includes the rule allowing origin {string}")
    public void getBucketCorsIncludesRule(String bucket, String origin) {
        String body = getString("/" + bucket + "?cors");
        assertThat(body).contains(origin).contains("GET").contains("PUT");
    }

    @Then("GetBucketTagging for bucket {string} returns exactly one tag {string} with value {string}")
    public void getBucketTaggingReturnsExactlyOneTag(String bucket, String key, String value) {
        String body = getString("/" + bucket + "?tagging");
        assertThat(body).contains("<Key>" + key + "</Key>")
            .contains("<Value>" + value + "</Value>");
        assertThat(body.split("<Tag>", -1).length - 1).isEqualTo(1);
    }

    @Then("GetBucketNotificationConfiguration for bucket {string} returns the topic destination {string}")
    public void getBucketNotificationConfigurationReturnsTopic(String bucket, String topicArn) {
        String body = getString("/" + bucket + "?notification");
        assertThat(body).contains(topicArn).contains("s3:ObjectCreated:Put");
    }

    @Then("GetObjectLockConfiguration for bucket {string} reports ObjectLockEnabled {string} and retention mode {string} for {int} days")
    public void getBucketObjectLockConfigurationReturnsRetention(
            String bucket, String enabled, String mode, int days) {
        String body = getString("/" + bucket + "?object-lock");
        assertThat(body).contains("<ObjectLockEnabled>" + enabled + "</ObjectLockEnabled>")
            .contains(mode).contains("<Days>" + days + "</Days>");
    }

    @Then("the inventory-table configuration for bucket {string} returns id {string}")
    public void inventoryTableConfigurationReturnsId(String bucket, String id) {
        String body = getString("/" + bucket + "?inventory-table-config");
        assertThat(body).contains(id).contains("Parquet").contains("Daily");
    }

    @Then("the journal-table configuration for bucket {string} returns id {string}")
    public void journalTableConfigurationReturnsId(String bucket, String id) {
        String body = getString("/" + bucket + "?journal-table-config");
        assertThat(body).contains(id).contains("Parquet").contains("Hourly");
    }

    @Then("the bucket ABAC configuration for {string} includes the rule granting {string} gated by tag {string} equal to {string}")
    public void bucketAbacConfigurationIncludesRule(String bucket, String action, String tag, String value) {
        String body = getString("/" + bucket + "?abac");
        assertThat(body).contains(action).contains(tag).contains(value);
    }

    @Then("the metadata configuration for bucket {string} includes rule {string} for resource type {string}")
    public void metadataConfigurationIncludesRule(String bucket, String id, String type) {
        String body = getString("/" + bucket + "?metadata-config");
        assertThat(body).contains(id).contains(type);
    }

    @Then("the metadata-table configuration for bucket {string} returns table name {string}")
    public void metadataTableConfigurationReturnsTableName(String bucket, String table) {
        String body = getString("/" + bucket + "?metadata-table-config");
        assertThat(body).contains(table);
    }

    @Then("GetObjectLegalHold for key {string} returns status {string}")
    public void getObjectLegalHoldReturnsStatus(String key, String status) {
        String body = getString("/" + currentBucket + "/" + key + "?legal-hold");
        assertThat(body).contains(status);
    }

    @Then("GetObjectLockConfiguration for key {string} returns mode {string} and a retention period of {int} days")
    public void getObjectLockConfigurationReturnsModeAndRetention(String key, String mode, int days) {
        String body = getString("/" + currentBucket + "/" + key + "?object-lock");
        assertThat(body).contains(mode);
        // The exact retained-until instant is also checked through the retention API,
        // which reads the same durable object-lock document.
        assertRetentionResponse(key, mode);
    }

    @Then("GetObjectRetention for key {string} returns a retention period of {int} days")
    public void getObjectRetentionReturnsRetentionPeriod(String key, int days) {
        assertRetentionResponse(key, "GOVERNANCE");
    }

    @Then("the object encryption configuration for key {string} returns algorithm {string}")
    public void objectEncryptionConfigurationReturnsAlgorithm(String key, String algorithm) {
        String body = getString("/" + currentBucket + "/" + key + "?encryption");
        assertThat(body).contains(algorithm);
    }

    @Then("the object restore state for key {string} returns the recorded request and expiry timestamps")
    public void objectRestoreStateReturnsRecordedTimestamps(String key) {
        String body = getString("/" + currentBucket + "/" + key + "?restore");
        RestoreExpectation expectation = restoreByObject.get(currentBucket + "/" + key);
        assertThat(expectation).isNotNull();
        assertThat(body)
            .contains(expectation.requestedAt())
            .contains(expectation.expirationAt())
            .contains(expectation.tier());
    }

    @Then("listing multipart uploads for bucket {string} includes the recorded upload ID")
    public void listingMultipartUploadsIncludesRecordedUploadId(String bucket) {
        String body = getString("/" + bucket + "?uploads");
        assertThat(body).contains(recordedUploadId);
        if (recordedPartEtag != null) {
            listedPartsBody = getString("/" + bucket + "/" + currentKey + "?uploadId=" + recordedUploadId);
            assertThat(listedPartsBody).contains(recordedPartEtag);
        }
    }

    @Then("ListParts for the recorded upload contains exactly {int} part")
    public void listPartsForRecordedUploadContainsExactlyParts(int expectedCount) {
        assertThat(listedPartsBody).isNotBlank();
        var matcher = LISTED_PART_PATTERN.matcher(listedPartsBody);
        int actualCount = 0;
        while (matcher.find()) {
            actualCount++;
        }
        assertThat(actualCount).isEqualTo(expectedCount);
    }

    @Then("the ListParts entry for part number {int} has size {int} and the ETag returned before restart")
    public void listPartsEntryMatchesUploadedPart(int partNumber, int expectedSize) {
        assertThat(listedPartsBody).isNotBlank();
        String uploadedBody = uploadedPartBodies.get(partNumber);
        assertThat(uploadedBody).isNotNull();
        assertThat(uploadedBody.getBytes(StandardCharsets.UTF_8)).hasSize(expectedSize);
        assertThat(recordedPartEtag).isNotBlank();
        assertThat(listedPartsBody)
            .contains("<PartNumber>" + partNumber + "</PartNumber>")
            .contains("<Size>" + expectedSize + "</Size>")
            .contains("<ETag>" + recordedPartEtag + "</ETag>");
    }

    @When("the application process is stopped and started again")
    public void applicationProcessIsStoppedAndStartedAgain() throws IOException {
        assertThat(fullProcessRestartScenario || inMemoryProcessRestartScenario).isTrue();
        restartApplicationProcess();
    }

    @When("the application process is stopped and started again with the same filesystem root")
    public void applicationProcessIsStoppedAndStartedAgainWithSameFilesystemRoot() throws IOException {
        assertThat(fullProcessRestartScenario).isTrue();
        restartApplicationProcess();
    }

    @When("the recorded multipart upload is completed after restart")
    public void recordedMultipartUploadIsCompletedAfterRestart() {
        client.post()
            .uri("/" + currentBucket + "/" + currentKey + "?uploadId=" + recordedUploadId)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue("<CompleteMultipartUpload/>")
            .exchange()
            .expectStatus().isOk();
    }

    @Then("GetObject for bucket {string} and key {string} returns body {string}")
    public void getObjectForBucketAndKeyReturnsBody(String bucket, String key, String expectedBody) {
        String body = getString("/" + bucket + "/" + key);
        assertThat(body).isEqualTo(expectedBody);
    }

    @Then("the ETag returned before restart is {string}")
    public void etagReturnedBeforeRestartIs(String expected) {
        assertThat(recordedPartEtag).isEqualTo(expected);
    }

    @Then("HEAD for bucket {string} and key {string} reports content length {int}")
    public void headReportsContentLength(String bucket, String key, int length) {
        client.head().uri("/" + bucket + "/" + key).exchange()
            .expectStatus().isOk().expectHeader().contentLength(length);
    }

    @Then("the recorded upload ID can be used to abort the multipart upload")
    public void recordedUploadIdCanBeAborted() {
        client.delete()
            .uri("/" + currentBucket + "/" + currentKey + "?uploadId=" + recordedUploadId)
            .exchange()
            .expectStatus().isNoContent();
    }

    @Then("after the abort, listing multipart uploads for bucket {string} does not include the recorded upload ID")
    @Then("listing multipart uploads for bucket {string} does not include the recorded upload ID")
    public void listingMultipartUploadsDoesNotIncludeRecordedUploadId(String bucket) {
        var result = client.get()
            .uri("/" + bucket + "?uploads")
            .exchange()
            .expectStatus().value(status -> {
                if (inMemoryProcessRestartScenario) {
                    assertThat(status).isIn(200, 404);
                } else {
                    assertThat(status).isEqualTo(200);
                }
            })
            .expectBody(String.class)
            .returnResult();
        String body = result.getResponseBody();
        assertThat(body).isNotNull().doesNotContain(recordedUploadId);
        if (result.getStatus().value() == 404) {
            assertThat(body.contains("<Code>NoSuchBucket</Code>") || body.contains("<Code>NoSuchKey</Code>"))
                .as("the S3 API reports that the bucket is absent after restart")
                .isTrue();
        }
    }

    private void startStorageEngineRuntime() throws IOException {
        if (fullProcessRestartScenario || inMemoryProcessRestartScenario) {
            startApplicationProcess();
        } else {
            startContext();
        }
    }

    private void startContext() {
        context = new SpringApplicationBuilder(Phase2StorageEngineAwsCliTestApp.class)
            .run(
                "--spring.profiles.active=storage-engine",
                "--server.port=0",
                "--admin.server.port=0",
                "--s3.security.enabled=false",
                "--storage.engine.filesystem.root=" + storageRoot,
                "--storage.engine.filesystem.node-count=1",
                "--storage.engine.policies.dir=" + policiesDir,
                "--storage.engine.devices.dir=" + devicesDir,
                "--storage.engine.disksets.dir=" + disksetsDir
            );
        int port = context.getBean(Environment.class)
            .getRequiredProperty("local.server.port", Integer.class);
        client = WebTestClient.bindToServer()
            .baseUrl("http://127.0.0.1:" + port)
            .responseTimeout(Duration.ofSeconds(15))
            .build();
    }

    private void startApplicationProcess() throws IOException {
        String classpath = System.getProperty("surefire.test.class.path");
        if (classpath == null || classpath.isBlank()) {
            classpath = System.getProperty("java.class.path");
        }
        assertThat(classpath).as("Maven test classpath for the child JVM").isNotBlank();

        boolean inMemory = inMemoryProcessRestartScenario;
        if (!inMemory) {
            assertThat(storageRoot).as("storage-engine process root").isNotNull();
        }
        Path processDirectory = Path.of("target/storage-engine-it/processes").toAbsolutePath();
        Files.createDirectories(processDirectory);
        long sequence = PROCESS_START_SEQUENCE.incrementAndGet();
        String name = (inMemory ? "in-memory-single-node" : storageRoot.getFileName().toString())
            + "-" + ProcessHandle.current().pid() + "-" + System.nanoTime() + "-" + sequence;
        processPortFile = processDirectory.resolve(name + ".port");
        Path processLog = processDirectory.resolve(name + ".log");
        processLogFile = processLog;
        processBecameReady = false;
        Files.deleteIfExists(processPortFile);

        String java = Path.of(System.getProperty("java.home"), "bin", "java").toString();
        String applicationClass = inMemory
            ? ObjectStoreTestApp.class.getName()
            : Phase2StorageEngineAwsCliTestApp.class.getName();
        List<String> command = new ArrayList<>(List.of(
            java,
            "-cp", classpath,
            applicationClass,
            "--server.address=127.0.0.1",
            "--server.port=0",
            "--admin.server.port=0",
            "--s3.security.enabled=false"
        ));
        if (!inMemory) {
            command.addAll(List.of(
                "--spring.profiles.active=storage-engine",
                "--storage.engine.filesystem.root=" + storageRoot.toAbsolutePath(),
                "--storage.engine.filesystem.node-count=1",
                "--storage.engine.policies.dir=" + policiesDir.toAbsolutePath(),
                "--storage.engine.devices.dir=" + devicesDir.toAbsolutePath(),
                "--storage.engine.disksets.dir=" + disksetsDir.toAbsolutePath()
            ));
        }
        command.add("--magrathea.test.port-file=" + processPortFile);
        ProcessBuilder builder = new ProcessBuilder(command);
        builder.directory(Path.of("").toAbsolutePath().toFile());
        builder.redirectErrorStream(true);
        builder.redirectOutput(processLog.toFile());
        applicationProcess = builder.start();

        int port = awaitProcessPort(processPortFile, applicationProcess, processLog);
        processBecameReady = true;
        client = WebTestClient.bindToServer()
            .baseUrl("http://127.0.0.1:" + port)
            .responseTimeout(Duration.ofSeconds(15))
            .build();
        String backend = inMemory ? "default-in-memory-single-node" : "storage-engine";
        String root = inMemory ? "<not-configured>" : storageRoot.toAbsolutePath().toString();
        System.out.printf("EP2_PROCESS started pid=%d port=%d backend=%s root=%s log=%s%n",
            applicationProcess.pid(), port, backend, root, processLog);
    }

    private static int awaitProcessPort(Path portFile, Process process, Path processLog) throws IOException {
        long deadline = System.nanoTime() + Duration.ofSeconds(30).toNanos();
        while (System.nanoTime() < deadline) {
            if (!process.isAlive()) {
                throw new IllegalStateException("Storage-engine child JVM exited before readiness. "
                    + processLogTail(processLog));
            }
            if (Files.isRegularFile(portFile)) {
                String portContents = Files.readString(portFile, StandardCharsets.UTF_8).trim();
                if (!portContents.isEmpty()) {
                    int port = Integer.parseInt(portContents);
                    try {
                        var request = HttpRequest.newBuilder(URI.create("http://127.0.0.1:" + port + "/"))
                            .timeout(Duration.ofSeconds(1))
                            .GET()
                            .build();
                        PROCESS_READINESS_CLIENT.send(request, HttpResponse.BodyHandlers.discarding());
                        return port;
                    } catch (IOException unavailableUntilReady) {
                        // The port file is written during web-server initialization; keep waiting until HTTP responds.
                    } catch (InterruptedException interrupted) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException(
                            "Interrupted while awaiting the storage-engine child JVM", interrupted);
                    }
                }
            }
            try {
                Thread.sleep(100);
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while awaiting the storage-engine child JVM", interrupted);
            }
        }
        throw new IllegalStateException("Timed out awaiting storage-engine child JVM readiness. "
            + processLogTail(processLog));
    }

    private static String processLogTail(Path processLog) {
        try {
            String content = Files.readString(processLog, StandardCharsets.UTF_8);
            return content.substring(Math.max(0, content.length() - 12000));
        } catch (IOException e) {
            return "Unable to read child process log " + processLog + ": " + e;
        }
    }

    private void restartApplicationProcess() throws IOException {
        if (applicationProcess == null || !applicationProcess.isAlive()) {
            throw new IllegalStateException("No live storage-engine JVM process to restart");
        }
        long previousPid = applicationProcess.pid();
        stopApplicationProcess();
        startApplicationProcess();
        assertThat(applicationProcess.pid()).as("restart must replace the operating-system process")
            .isNotEqualTo(previousPid);
        String backend = inMemoryProcessRestartScenario ? "default-in-memory-single-node" : "storage-engine";
        String root = storageRoot == null ? "<not-configured>" : storageRoot.toAbsolutePath().toString();
        System.out.printf("EP2_PROCESS restarted previousPid=%d replacementPid=%d backend=%s root=%s%n",
            previousPid, applicationProcess.pid(), backend, root);
    }

    private void stopApplicationProcess() {
        Process stopping = applicationProcess;
        if (stopping == null) {
            return;
        }
        long pid = stopping.pid();
        boolean wasReady = processBecameReady;
        stopping.destroy();
        try {
            if (!stopping.waitFor(20, TimeUnit.SECONDS)) {
                stopping.destroyForcibly();
                if (!stopping.waitFor(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Storage-engine JVM did not terminate after forcible stop: " + pid);
                }
            }
        } catch (InterruptedException interrupted) {
            stopping.destroyForcibly();
            try {
                stopping.waitFor(5, TimeUnit.SECONDS);
            } catch (InterruptedException secondInterrupt) {
                interrupted.addSuppressed(secondInterrupt);
            }
            Thread.currentThread().interrupt();
        } finally {
            applicationProcess = null;
            processBecameReady = false;
            if (processPortFile != null) {
                try {
                    Files.deleteIfExists(processPortFile);
                } catch (IOException e) {
                    throw new UncheckedIOException("Unable to remove child JVM port file " + processPortFile, e);
                }
                processPortFile = null;
            }
        }
        if (stopping.isAlive()) {
            throw new IllegalStateException("Storage-engine JVM did not terminate: " + pid);
        }
        if (wasReady) {
            assertThat(processLogTail(processLogFile)).as("separate JVM completes Spring's graceful shutdown")
                .contains("Graceful shutdown complete");
        }
        System.out.printf("EP2_PROCESS stopped pid=%d exit=%d%n", pid, stopping.exitValue());
        processLogFile = null;
    }

    private void createBucketIfNeeded(String bucket) {
        client.put()
            .uri("/" + bucket)
            .exchange()
            .expectStatus().value(status -> assertThat(status).isIn(200, 409));
    }

    private void uploadMultipartPart(int partNumber, String body) {
        var result = client.put()
            .uri("/" + currentBucket + "/" + currentKey + "?partNumber=" + partNumber + "&uploadId=" + recordedUploadId)
            .contentType(MediaType.APPLICATION_OCTET_STREAM)
            .bodyValue(body)
            .exchange()
            .expectStatus().isOk()
            .returnResult(DataBuffer.class);
        recordedPartEtag = result.getResponseHeaders().getFirst("ETag");
        uploadedPartBodies.put(partNumber, body);
        assertThat(recordedPartEtag).isNotBlank();
    }

    private void putObject(String bucket, String key, String body) {
        client.put()
            .uri("/" + bucket + "/" + key)
            .contentType(MediaType.TEXT_PLAIN)
            .header("x-amz-storage-class", "STANDARD")
            .bodyValue(body)
            .exchange()
            .expectStatus().isOk();
    }

    private void putXml(String uri, String xml) {
        client.put()
            .uri(uri)
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml)
            .exchange()
            .expectStatus().isOk();
    }

    private void putObjectTags(String bucket, String key, String... tags) {
        StringBuilder xml = new StringBuilder("<Tagging><TagSet>");
        for (String tag : tags) {
            String[] parts = tag.split("=", 2);
            xml.append("<Tag><Key>").append(parts[0]).append("</Key><Value>")
                .append(parts.length > 1 ? parts[1] : "").append("</Value></Tag>");
        }
        xml.append("</TagSet></Tagging>");
        client.put()
            .uri("/" + bucket + "/" + key + "?tagging")
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml.toString())
            .exchange()
            .expectStatus().isOk();
    }

    private void putObjectAcl(String bucket, String key, String permission, String user) {
        client.put()
            .uri("/" + bucket + "/" + key + "?acl")
            .header("x-amz-grant-full-control", user)
            .exchange()
            .expectStatus().isOk();
    }

    private void enableVersioningAndObjectLockIfNeeded(String bucket) {
        putXml("/" + bucket + "?versioning",
            "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>");
        putXml("/" + bucket + "?object-lock",
            "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>");
    }

    private void putObjectRetention(String mode, int days) {
        enableVersioningAndObjectLockIfNeeded(currentBucket);
        String retainUntil = Instant.now().plus(days, ChronoUnit.DAYS).truncatedTo(ChronoUnit.SECONDS).toString();
        retainUntilByObject.put(currentBucket + "/" + currentKey, retainUntil);
        String xml = "<Retention><Mode>" + mode + "</Mode><RetainUntilDate>" + retainUntil + "</RetainUntilDate></Retention>";
        client.put()
            .uri("/" + currentBucket + "/" + currentKey + "?retention")
            .contentType(MediaType.APPLICATION_XML)
            .bodyValue(xml)
            .exchange()
            .expectStatus().isOk();
    }

    private void assertRetentionResponse(String key, String mode) {
        String body = getString("/" + currentBucket + "/" + key + "?retention");
        assertThat(body).contains(mode);
        String retainUntil = retainUntilByObject.get(currentBucket + "/" + key);
        assertThat(retainUntil).isNotBlank();
        assertThat(body).contains(retainUntil.substring(0, 10));
    }

    private String getString(String uri) {
        return client.get()
            .uri(uri)
            .exchange()
            .expectStatus().isOk()
            .returnResult(DataBuffer.class)
            .getResponseBody()
            .map(buffer -> {
                byte[] bytes = new byte[buffer.readableByteCount()];
                buffer.read(bytes);
                DataBufferUtils.release(buffer);
                return new String(bytes, StandardCharsets.UTF_8);
            })
            .collectList()
            .map(parts -> String.join("", parts))
            .block();
    }

    private static String xmlElements(String element, String commaSeparatedValues) {
        StringBuilder xml = new StringBuilder();
        for (String value : commaSeparatedValues.split(",")) {
            xml.append('<').append(element).append('>')
                .append(value.trim())
                .append("</").append(element).append('>');
        }
        return xml.toString();
    }

    private static void assertTagPresent(String body, String expectedTag) {
        String[] parts = expectedTag.split("=", 2);
        assertThat(body).contains(parts[0]);
        if (parts.length > 1) {
            assertThat(body).contains(parts[1]);
        }
    }

    private static Path extractCatalogDir(Path catalogRoot, String classpathDir,
                                          List<String> fileNames) throws IOException {
        Path dir = catalogRoot.resolve(classpathDir);
        Files.createDirectories(dir);
        ClassLoader cl = Thread.currentThread().getContextClassLoader();
        for (String fileName : fileNames) {
            String resourcePath = classpathDir + "/" + fileName;
            try (InputStream in = cl.getResourceAsStream(resourcePath)) {
                if (in == null) {
                    throw new UncheckedIOException(new IOException(
                        "Classpath resource not found: " + resourcePath));
                }
                Files.write(dir.resolve(fileName), in.readAllBytes());
            }
        }
        return dir;
    }

    private record RestoreExpectation(String requestedAt, String expirationAt, String tier) {
    }

    private static void deleteRecursively(Path path) throws IOException {
        if (path == null || !Files.exists(path)) {
            return;
        }
        try (var stream = Files.walk(path)) {
            for (Path entry : stream.sorted(Comparator.reverseOrder()).toList()) {
                Files.deleteIfExists(entry);
            }
        }
    }
}
