package com.example.magrathea.s3api.awscli;

import com.example.magrathea.reactive.s3testfixture.persistence.InMemoryReactiveBucketRepository;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;
import com.example.magrathea.reactive.s3testfixture.persistence.InMemoryReactiveMultipartUploadRepository;
import com.example.magrathea.reactive.s3testfixture.persistence.InMemoryReactiveS3ObjectRepository;
import com.example.magrathea.s3api.adapter.web.S3BucketConfigHandler;
import com.example.magrathea.s3api.testfixture.BucketPolicySizeFixture;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.When;
import io.cucumber.java.en.Then;
import org.junit.jupiter.api.Assumptions;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.io.IOException;
import java.nio.file.*;
import java.time.Duration;
import java.util.*;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.*;

public class AwsCliObjectSteps {

    private static final Duration AWS_CLI_PREFLIGHT_TIMEOUT = Duration.ofSeconds(5);
    private static final AwsCliPreflight AWS_CLI_PREFLIGHT = checkAwsCliPreflight();

    @LocalServerPort
    private int port;

    @Autowired
    private InMemoryReactiveBucketRepository bucketRepository;

    @Autowired
    private InMemoryReactiveS3ObjectRepository objectRepository;

    @Autowired
    private InMemoryReactiveMultipartUploadRepository multipartUploadRepository;

    @Autowired
    private S3BucketConfigHandler bucketConfigHandler;

    private String currentBucket;
    private String currentKey;
    private String currentContent;
    private String retrievedContent;
    private int exitCode;
    private String stdout;
    private String stderr;
    private String currentUploadId;
    private String currentPartETag;
    private boolean deleteObjectsQuiet;
    private String paddedPolicy;

    private String getEndpoint() {
        return "http://localhost:" + port;
    }

    private String[] awsCommand(String... args) {
        var cmd = new ArrayList<String>();
        cmd.add("aws");
        cmd.add("--endpoint-url");
        cmd.add(getEndpoint());
        cmd.add("s3api");
        cmd.addAll(Arrays.asList(args));
        return cmd.toArray(new String[0]);
    }

    private int runAws(String... args) throws Exception {
        var pb = new ProcessBuilder(awsCommand(args));
        pb.redirectErrorStream(true);
        var env = pb.environment();
        env.putIfAbsent("AWS_ACCESS_KEY_ID", "test");
        env.putIfAbsent("AWS_SECRET_ACCESS_KEY", "test");
        env.putIfAbsent("AWS_DEFAULT_REGION", "us-east-1");
        env.putIfAbsent("AWS_EC2_METADATA_DISABLED", "true");
        var proc = pb.start();
        stdout = new String(proc.getInputStream().readAllBytes());
        stderr = "";
        exitCode = proc.waitFor();
        return exitCode;
    }

    private static AwsCliPreflight checkAwsCliPreflight() {
        try {
            Process process = new ProcessBuilder("aws", "--version").start();
            boolean finished = process.waitFor(AWS_CLI_PREFLIGHT_TIMEOUT.toSeconds(), TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                return new AwsCliPreflight(false, "AWS CLI binary not available on PATH: `aws --version` timed out");
            }
            if (process.exitValue() != 0) {
                String stderr = new String(process.getErrorStream().readAllBytes());
                return new AwsCliPreflight(false, "AWS CLI preflight failed with exit " + process.exitValue() + ": " + stderr);
            }
            String stdout = new String(process.getInputStream().readAllBytes());
            return new AwsCliPreflight(true, stdout.trim());
        } catch (IOException e) {
            return new AwsCliPreflight(false, "AWS CLI binary not available on PATH: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new AwsCliPreflight(false, "AWS CLI preflight interrupted");
        }
    }

    private Path writeTempFile(String content) throws Exception {
        var path = Files.createTempFile("magrathea-", ".txt");
        Files.writeString(path, content);
        return path;
    }

    private void storeObjectViaAwsCliWithUserMetadata(Map<String, String> metadata) throws Exception {
        var body = writeTempFile(currentContent);
        try {
            var args = new ArrayList<String>(List.of("put-object", "--bucket", currentBucket,
                "--key", currentKey, "--body", body.toString()));
            if (!metadata.isEmpty()) {
                var metadataArgument = metadata.entrySet().stream()
                    .map(entry -> entry.getKey() + "=" + entry.getValue())
                    .collect(java.util.stream.Collectors.joining(","));
                args.add("--metadata");
                args.add(metadataArgument);
            }
            runAws(args.toArray(String[]::new));
        } finally {
            Files.deleteIfExists(body);
        }
    }

    private JsonNode headObjectUserMetadata() throws Exception {
        runAws("head-object", "--bucket", currentBucket, "--key", currentKey, "--output", "json");
        assertEquals(0, exitCode, "HeadObject should succeed. Output: " + stdout);
        return JsonMapper.builder().build().readTree(stdout).path("Metadata");
    }

    @Before
    public void resetRepositories() {
        Assumptions.assumeTrue(AWS_CLI_PREFLIGHT.available(), AWS_CLI_PREFLIGHT.reason());
        bucketRepository.reset();
        objectRepository.reset();
        multipartUploadRepository.reset();
        bucketConfigHandler.resetInMemoryConfigurations();
        currentBucket = null;
        currentKey = null;
        currentContent = null;
        retrievedContent = null;
        exitCode = 0;
        stdout = "";
        stderr = "";
        currentUploadId = null;
        currentPartETag = null;
        paddedPolicy = null;
    }

    // ── Given steps ──

    @Given("the S3 API is running with the single-node in-memory backend and no storage-engine profile active")
    public void s3ApiRunningWithSingleNodeBackend() {
        // Verified by Spring context configuration: AwsCliTestApp component-scans
        // com.example.magrathea.objectstore and com.example.magrathea.reactive with no
        // "storage-engine" profile or property active, so Spring's implicit "default"
        // profile applies and the S3 object and bucket repositories resolve to the
        // in-memory reactive adapters (InMemoryReactiveS3ObjectRepository,
        // InMemoryReactiveBucketRepository), matching @Profile({"single-node", "default"}).
        // Per ADR-0014/README.md, "single-node" is documented as suitable for
        // development and single-node/test deployments, not durable production storage.
    }

    @Given("an object key {string}")
    public void anObjectKey(String key) {
        currentKey = key;
    }

    @Given("a bucket name {string}")
    public void aBucketName(String bucketName) {
        currentBucket = bucketName;
    }

    @Given("bucket {string} exists")
    public void bucketExists(String bucketName) throws Exception {
        currentBucket = bucketName;
        // Create bucket via AWS CLI after the scenario hook clears in-memory state.
        runAws("create-bucket", "--bucket", bucketName);
        assertEquals(0, exitCode, "Bucket should be created via CLI. Output: " + stdout);
    }

    @Given("bucket {string} does not exist")
    public void bucketDoesNotExist(String bucketName) throws Exception {
        currentBucket = bucketName;
        runAws("head-bucket", "--bucket", bucketName);
        assertNotEquals(0, exitCode, "Bucket should not exist: " + stdout);
    }

    @Given("an object with key {string} and content {string}")
    public void anObjectWithKeyAndContent(String key, String content) throws Exception {
        currentKey = key;
        currentContent = content;
    }

    @Given("object {string} exists with content {string}")
    public void objectExistsWithContent(String key, String content) throws Exception {
        currentKey = key;
        currentContent = content;
        var body = writeTempFile(content);
        runAws("put-object", "--bucket", currentBucket, "--key", key, "--body", body.toString());
        assertEquals(0, exitCode, "Object should exist after put-object. Output: " + stdout);
        Files.deleteIfExists(body);
    }

    @Given("object {string} contains {string} with user metadata:")
    public void objectContainsWithUserMetadata(String key, String content, DataTable metadata) throws Exception {
        currentKey = key;
        currentContent = content;
        storeObjectViaAwsCliWithUserMetadata(metadata.asMap(String.class, String.class));
        assertEquals(0, exitCode, "Object with metadata should exist. Output: " + stdout);
    }

    @Given("object {string} is stored in bucket {string} with body {string}")
    public void objectIsStoredInBucketWithBody(String key, String bucket, String body) throws Exception {
        objectExistsInBucket(key, bucket, body);
    }

    @Given("object {string} exists in bucket {string} with content {string}")
    public void objectExistsInBucket(String key, String bucket, String content) throws Exception {
        currentBucket = bucket;
        objectExistsWithContent(key, content);
    }

    @Given("object {string} exists")
    public void objectExists(String key) throws Exception {
        objectExistsWithContent(key, "dummy content");
    }

    @Given("object {string} does not exist")
    public void objectDoesNotExist(String key) throws Exception {
        // Verify it doesn't exist via head-object
        runAws("head-object", "--bucket", currentBucket, "--key", key);
        assertNotEquals(0, exitCode, "Object should not exist");
    }

    // ── When steps ──

    @When("the object is stored via AWS CLI with default headers")
    public void objectStoredViaAwsCliWithDefaultHeaders() throws Exception {
        var body = writeTempFile(currentContent);
        // Run aws s3api put-object WITHOUT specifying extra headers
        // AWS CLI will send its default headers (x-amz-checksum-crc64nvme, X-Amz-Date, etc.)
        runAws("put-object", "--bucket", currentBucket, "--key", currentKey,
            "--body", body.toString());
        Files.deleteIfExists(body);
    }

    @When("the object is stored via AWS CLI with user metadata")
    public void objectStoredViaAwsCliWithUserMetadata(DataTable metadata) throws Exception {
        storeObjectViaAwsCliWithUserMetadata(metadata.asMap(String.class, String.class));
    }

    @When("the object is overwritten via AWS CLI with content {string} and user metadata")
    public void objectOverwrittenViaAwsCliWithContentAndUserMetadata(
            String content, DataTable metadata) throws Exception {
        currentContent = content;
        storeObjectViaAwsCliWithUserMetadata(metadata.asMap(String.class, String.class));
    }

    @When("the object is stored via AWS CLI in bucket {string}")
    public void objectStoredViaAwsCliInBucket(String bucket) throws Exception {
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", bucket, "--key", currentKey,
            "--body", body.toString());
        Files.deleteIfExists(body);
    }

    @Then("the AWS CLI exit code is {int}")
    public void awsCliExitCodeIs(int expectedCode) {
        assertEquals(expectedCode, exitCode,
            "AWS CLI should exit with code " + expectedCode + ". Output: " + stdout);
    }

    @Then("the AWS CLI exit code is non-zero")
    public void awsCliExitCodeIsNonZero() {
        assertNotEquals(0, exitCode,
            "AWS CLI should exit with non-zero code (failure)");
    }

    @When("the object is stored via S3 API")
    public void objectStored() throws Exception {
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", currentBucket, "--key", currentKey, "--body", body.toString());
        Files.deleteIfExists(body);
    }

    @When("the object is stored via S3 API with storage class {string}")
    public void objectStoredWithStorageClass(String storageClass) throws Exception {
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", currentBucket, "--key", currentKey,
            "--body", body.toString(), "--storage-class", storageClass);
        Files.deleteIfExists(body);
    }

    @When("the object is stored via AWS CLI with storage class {string}")
    public void awsCliObjectStoredWithStorageClass(String storageClass) throws Exception {
        objectStoredWithStorageClass(storageClass);
    }

    @When("the object is stored via S3 API in bucket {string}")
    public void objectStoredInBucket(String bucket) throws Exception {
        currentBucket = bucket;
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", bucket, "--key", currentKey, "--body", body.toString());
        Files.deleteIfExists(body);
    }

    @When("the object is retrieved via S3 API")
    public void objectRetrieved() throws Exception {
        var outFile = Files.createTempFile("magrathea-out-", ".txt");
        runAws("get-object", "--bucket", currentBucket, "--key", currentKey, outFile.toString());
        if (exitCode == 0) {
            retrievedContent = Files.readString(outFile);
        }
        Files.deleteIfExists(outFile);
    }

    @When("the object with key {string} is retrieved via S3 API")
    public void objectWithKeyRetrieved(String key) throws Exception {
        currentKey = key;
        objectRetrieved();
    }

    @When("the object with key {string} is retrieved in bucket {string} via S3 API")
    public void objectWithKeyRetrievedInBucket(String key, String bucket) throws Exception {
        currentBucket = bucket;
        currentKey = key;
        objectRetrieved();
    }

    @When("object versions are listed via S3 API")
    public void objectVersionsListed() throws Exception {
        runAws("list-object-versions", "--bucket", currentBucket, "--output", "json");
    }

    @When("object {string} is copied to {string} in bucket {string}")
    public void objectCopiedToBucket(String sourceKey, String targetKey, String targetBucket) throws Exception {
        currentBucket = targetBucket;
        currentKey = targetKey;
        runAws("copy-object", "--bucket", targetBucket, "--key", targetKey,
            "--copy-source", "/test-bucket/" + sourceKey);
    }

    @When("object {string} is copied to {string} with metadata directive {string} and user metadata:")
    public void copyWithUserMetadata(String source, String target, String directive, DataTable metadata) throws Exception {
        currentKey = target;
        var args = new ArrayList<String>(List.of("copy-object", "--bucket", currentBucket,
            "--key", target, "--copy-source", "/" + currentBucket + "/" + source,
            "--metadata", metadata.asMap(String.class, String.class).entrySet().stream()
                .map(entry -> entry.getKey() + "=" + entry.getValue())
                .collect(java.util.stream.Collectors.joining(","))));
        if (!"DEFAULT".equals(directive)) {
            args.add("--metadata-directive");
            args.add(directive);
        }
        runAws(args.toArray(String[]::new));
    }

    @When("object {string} is copied to {string} with source condition {string} value {string}")
    public void copyWithSourceCondition(String source, String target, String condition, String value) throws Exception {
        currentKey = target;
        runAws("copy-object", "--bucket", currentBucket, "--key", target,
            "--copy-source", "/" + currentBucket + "/" + source,
            "--copy-source-" + condition, value);
    }

    @When("object {string} is copied to {string} with directive REPLACE and no user metadata")
    public void copyReplacingWithNoUserMetadata(String source, String target) throws Exception {
        currentKey = target;
        runAws("copy-object", "--bucket", currentBucket, "--key", target,
            "--copy-source", "/" + currentBucket + "/" + source,
            "--metadata-directive", "REPLACE");
    }

    @Then("object {string} has exactly user metadata JSON {string}")
    public void objectHasExactlyUserMetadata(String key, String expectedJson) throws Exception {
        currentKey = key;
        var actual = headObjectUserMetadata();
        assertEquals(JsonMapper.builder().build().readTree(expectedJson), actual,
            "HeadObject metadata should match exactly: " + stdout);
    }

    @When("the following tag set is applied to object {string} in bucket {string} via PutObjectTagging")
    public void applyObjectTagSet(String key, String bucket, DataTable tags) throws Exception {
        var tagging = JsonMapper.builder().build().writeValueAsString(
            Map.of("TagSet", tags.asMaps(String.class, String.class)));
        runAws("put-object-tagging", "--bucket", bucket, "--key", key, "--tagging", tagging);
    }

    @When("object tags are requested for {string} in bucket {string}")
    public void objectTagsRequestedInBucket(String key, String bucket) throws Exception {
        runAws("get-object-tagging", "--bucket", bucket, "--key", key, "--output", "json");
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string}")
    public void copyWithTaggingDirective(String source, String destination, String bucket, String directive) throws Exception {
        var args = new ArrayList<String>(List.of("copy-object", "--bucket", bucket, "--key", destination,
            "--copy-source", bucket + "/" + source));
        if (!"DEFAULT".equals(directive)) {
            args.add("--tagging-directive");
            args.add(directive);
        }
        runAws(args.toArray(String[]::new));
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string} and tagging header {string}")
    public void copyWithTaggingDirectiveAndHeader(String source, String destination, String bucket,
                                                  String directive, String tags) throws Exception {
        runAws("copy-object", "--bucket", bucket, "--key", destination, "--copy-source", bucket + "/" + source,
            "--tagging-directive", directive, "--tagging", tags);
    }

    @Then("the copy request fails with S3 error code {string}")
    public void copyFailsWithCode(String code) {
        assertNotEquals(0, exitCode, stdout);
        assertTrue(stdout.contains(code), stdout);
    }

    @When("the S3 GetObject API fetches object {string} from bucket {string} without a Range header")
    public void fetchObjectWithoutRange(String key, String bucket) throws Exception {
        objectWithKeyRetrievedInBucket(key, bucket);
    }

    @Then("the response body is {string}")
    public void responseBodyIs(String expected) {
        assertEquals(expected, retrievedContent);
    }

    @Then("the GetObjectTagging response returns exactly these tags:")
    public void objectTaggingReturnsExactly(DataTable tags) throws Exception {
        var actual = new java.util.HashMap<String, String>();
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), stdout);
        tagSet.forEach(tag -> actual.put(tag.path("Key").asText(), tag.path("Value").asText()));
        var expected = new java.util.HashMap<String, String>();
        tags.asMaps(String.class, String.class).forEach(row -> expected.put(row.get("Key"), row.get("Value")));
        assertEquals(expected.size(), tagSet.size(), stdout);
        assertEquals(expected, actual, stdout);
    }

    @Then("the GetObjectTagging response contains an empty tag set")
    public void objectTaggingReturnsEmptySet() throws Exception {
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), stdout);
        assertEquals(0, tagSet.size(), stdout);
    }

    @When("HEAD request is sent for object {string}")
    public void headObject(String key) throws Exception {
        currentKey = key;
        runAws("head-object", "--bucket", currentBucket, "--key", key);
    }

    @Then("AWS CLI HeadObject contains user metadata {string} with value {string}")
    public void awsCliHeadObjectContainsUserMetadata(String key, String expectedValue) throws Exception {
        var metadata = headObjectUserMetadata();
        assertTrue(metadata.isObject(), "HeadObject should return a Metadata object: " + stdout);
        assertEquals(expectedValue, metadata.path(key).asText(),
            "HeadObject should return user metadata " + key + ": " + stdout);
    }

    @Then("AWS CLI HeadObject does not contain user metadata {string}")
    public void awsCliHeadObjectDoesNotContainUserMetadata(String key) throws Exception {
        var metadata = headObjectUserMetadata();
        assertTrue(metadata.isObject(), "HeadObject should return a Metadata object: " + stdout);
        assertFalse(metadata.has(key), "HeadObject should not retain superseded user metadata " + key + ": " + stdout);
    }

    @Then("AWS CLI HeadObject reports ContentLength {int} and ETag {string}")
    public void awsCliHeadObjectReportsContentLengthAndEtag(int expectedLength, String expectedEtag) throws Exception {
        runAws("head-object", "--bucket", currentBucket, "--key", currentKey, "--output", "json");
        assertEquals(0, exitCode, "HeadObject should succeed. Output: " + stdout);
        var metadata = JsonMapper.builder().build().readTree(stdout);
        assertEquals(expectedLength, metadata.path("ContentLength").asInt(),
            "HeadObject ContentLength should match the stored object's byte size: " + stdout);
        assertEquals(expectedEtag, metadata.path("ETag").asText(),
            "HeadObject ETag should match the stored representation: " + stdout);
    }

    @When("the bucket is created via AWS CLI")
    public void bucketCreatedViaAwsCli() throws Exception {
        runAws("create-bucket", "--bucket", currentBucket);
    }

    @When("the buckets are listed via AWS CLI")
    public void bucketsListedViaAwsCli() throws Exception {
        runAws("list-buckets");
    }

    @When("HEAD request is sent for bucket {string}")
    public void headBucket(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("head-bucket", "--bucket", bucket);
    }

    @When("bucket location is requested via AWS CLI for {string}")
    public void bucketLocationRequestedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("get-bucket-location", "--bucket", bucket);
    }

    @When("bucket versioning is requested via AWS CLI for {string}")
    public void bucketVersioningRequestedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("get-bucket-versioning", "--bucket", bucket);
    }

    @When("bucket versioning is set via AWS CLI for {string} to {string}")
    public void bucketVersioningSetViaAwsCli(String bucket, String status) throws Exception {
        currentBucket = bucket;
        runAws("put-bucket-versioning", "--bucket", bucket,
            "--versioning-configuration", "Status=" + status);
    }

    @When("the bucket {string} is deleted via AWS CLI")
    public void bucketDeletedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("delete-bucket", "--bucket", bucket);
    }

    /**
     * AWS CLI validation mode for the shared bucket-configuration enforcement scenarios
     * (AGENTS.md §B.4: WebTestClient and AWS CLI reuse the same feature text; only the
     * transport differs). The CLI submits the same configuration document the
     * WebTestClient glue submits, through the real {@code aws s3api} command.
     */
    @When("bucket public access block is configured for {string} with blockPublicAcls {string}, "
        + "ignorePublicAcls {string}, blockPublicPolicy {string}, restrictPublicBuckets {string}")
    public void bucketPublicAccessBlockConfiguredViaAwsCli(String bucket, String blockPublicAcls,
                                                           String ignorePublicAcls, String blockPublicPolicy,
                                                           String restrictPublicBuckets) throws Exception {
        currentBucket = bucket;
        runAws("put-public-access-block", "--bucket", bucket,
            "--public-access-block-configuration",
            "BlockPublicAcls=" + blockPublicAcls + ",IgnorePublicAcls=" + ignorePublicAcls
                + ",BlockPublicPolicy=" + blockPublicPolicy + ",RestrictPublicBuckets=" + restrictPublicBuckets);
    }

    @When("bucket policy is set for {string} to a public read policy")
    public void bucketPublicReadPolicySetViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        var policy = "{\"Version\":\"2012-10-17\",\"Statement\":[{\"Effect\":\"Allow\","
            + "\"Principal\":\"*\",\"Action\":\"s3:GetObject\","
            + "\"Resource\":\"arn:aws:s3:::" + bucket + "/*\"}]}";
        var file = writeTempFile(policy);
        try {
            runAws("put-bucket-policy", "--bucket", bucket, "--policy", "file://" + file);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @When("bucket policy is submitted for {string} as JSON:")
    public void bucketPolicySubmittedAsJsonViaAwsCli(String bucket, String policy) throws Exception {
        var file = writeTempFile(policy);
        try {
            runAws("put-bucket-policy", "--bucket", bucket, "--policy", "file://" + file);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @When("bucket policy is requested for {string}")
    public void bucketPolicyRequestedViaAwsCli(String bucket) throws Exception {
        runAws("get-bucket-policy", "--bucket", bucket, "--output", "json");
    }

    @When("a private policy for {string} is padded to exactly {int} UTF-8 bytes and submitted")
    public void paddedPrivatePolicySubmitted(String bucket, int byteLength) throws Exception {
        paddedPolicy = BucketPolicySizeFixture.paddedPrivatePolicy(bucket, byteLength);
        bucketPolicySubmittedAsJsonViaAwsCli(bucket, paddedPolicy);
    }

    @When("a Unicode private policy for {string} is padded to exactly {int} UTF-8 bytes and submitted")
    public void paddedUnicodePrivatePolicySubmitted(String bucket, int byteLength) throws Exception {
        paddedPolicy = BucketPolicySizeFixture.paddedUnicodePrivatePolicy(bucket, byteLength);
        bucketPolicySubmittedAsJsonViaAwsCli(bucket, paddedPolicy);
    }

    @Then("the returned policy matches the padded private policy for {string}")
    public void returnedPaddedPolicyMatches(String bucket) {
        assertNotNull(paddedPolicy, "A padded policy must be submitted first for " + bucket);
        assertEquals(0, exitCode, "GetBucketPolicy should succeed. Output: " + stdout);
        var policy = JsonMapper.builder().build().readTree(stdout).path("Policy");
        assertTrue(policy.isString(), "GetBucketPolicy must return a policy document: " + stdout);
        assertEquals(paddedPolicy, policy.asString());
    }

    @Then("the returned bucket policy is JSON:")
    public void returnedBucketPolicyIsJson(String expected) {
        assertEquals(0, exitCode, "get-bucket-policy should succeed. Output: " + stdout);
        var mapper = JsonMapper.builder().build();
        var policy = mapper.readTree(stdout).path("Policy");
        assertTrue(policy.isString(), "GetBucketPolicy must return a policy document: " + stdout);
        assertEquals(mapper.readTree(expected), mapper.readTree(policy.asString()));
    }

    @Then("the response body contains {string}")
    public void responseBodyContains(String fragment) {
        assertNotEquals(0, exitCode,
            "The AWS CLI must report the rejected request as a failure. Output: " + stdout);
        assertTrue(stdout.contains(fragment),
            "Expected the S3 service message in the AWS CLI error output: " + stdout);
    }

    @When("the objects are listed via AWS CLI")
    public void objectsListedViaAwsCli() throws Exception {
        runAws("list-objects", "--bucket", currentBucket);
    }

    @When("the objects are listed via AWS CLI V2")
    public void objectsListedViaAwsCliV2() throws Exception {
        runAws("list-objects-v2", "--bucket", currentBucket);
    }

    @When("the object is deleted via AWS CLI")
    public void objectDeletedViaAwsCli() throws Exception {
        runAws("delete-object", "--bucket", currentBucket, "--key", currentKey);
    }

    @When("the object with key {string} is deleted via AWS CLI")
    public void objectWithKeyDeletedViaAwsCli(String key) throws Exception {
        currentKey = key;
        objectDeletedViaAwsCli();
    }

    @When("the {string} sends a DeleteObjects request for bucket {string} with Quiet {string} for the requested keys")
    public void deleteObjectsViaAwsCli(String client, String bucket, String quiet, DataTable table) throws Exception {
        assertEquals("AWS CLI", client);
        assertEquals(currentBucket, bucket, "DeleteObjects must target the prepared bucket");
        assertTrue("true".equalsIgnoreCase(quiet) || "false".equalsIgnoreCase(quiet),
            "Quiet must be the literal true or false");
        deleteObjectsQuiet = Boolean.parseBoolean(quiet);
        var json = new StringBuilder("{\"Objects\":[");
        var keys = table.asList();
        for (int index = 0; index < keys.size(); index++) {
            if (index > 0) json.append(',');
            json.append("{\"Key\":").append(jsonString(keys.get(index))).append('}');
        }
        json.append("],\"Quiet\":").append(deleteObjectsQuiet).append('}');
        var requestFile = writeTempFile(json.toString());
        try {
            runAws("delete-objects", "--bucket", bucket, "--delete", "file://" + requestFile);
        } finally {
            Files.deleteIfExists(requestFile);
        }
    }

    @When("the {string} sends a DeleteObjects request for bucket {string} with Quiet {string} for entries")
    public void deleteObjectsEntriesViaAwsCli(String client, String bucket, String quiet, DataTable table) throws Exception {
        assertEquals("AWS CLI", client);
        assertEquals(currentBucket, bucket, "DeleteObjects must target the prepared bucket");
        assertTrue("true".equalsIgnoreCase(quiet) || "false".equalsIgnoreCase(quiet),
            "Quiet must be the literal true or false");
        deleteObjectsQuiet = Boolean.parseBoolean(quiet);
        var objects = new StringBuilder("[ ");
        var entries = table.asMaps(String.class, String.class);
        for (int index = 0; index < entries.size(); index++) {
            if (index > 0) objects.append(',');
            var entry = entries.get(index);
            var key = entry.get("key");
            assertNotNull(key, "DeleteObjects entry must include a key");
            objects.append("{\"Key\":").append(jsonString(key));
            var versionId = entry.get("versionId");
            if (versionId != null && !versionId.isBlank()) {
                objects.append(",\"VersionId\":").append(jsonString(versionId));
            }
            objects.append('}');
        }
        objects.append(" ]");
        var request = "{\"Objects\":" + objects + ",\"Quiet\":" + deleteObjectsQuiet + "}";
        var requestFile = writeTempFile(request);
        try {
            runAws("delete-objects", "--bucket", bucket, "--delete", "file://" + requestFile);
        } finally {
            Files.deleteIfExists(requestFile);
        }
    }

    @When("the {string} sends a DeleteObjects request for bucket {string} selecting version {string} of key {string} with Quiet {string}")
    public void deleteObjectsSelectingVersionViaAwsCli(
            String client, String bucket, String versionId, String key, String quiet) throws Exception {
        assertEquals("AWS CLI", client);
        assertEquals(currentBucket, bucket, "DeleteObjects must target the prepared bucket");
        assertTrue("true".equalsIgnoreCase(quiet) || "false".equalsIgnoreCase(quiet),
            "Quiet must be the literal true or false");
        deleteObjectsQuiet = Boolean.parseBoolean(quiet);
        var json = "{\"Objects\":[{\"Key\":" + jsonString(key)
            + ",\"VersionId\":" + jsonString(versionId) + "}],\"Quiet\":" + deleteObjectsQuiet + "}";
        var requestFile = writeTempFile(json);
        try {
            runAws("delete-objects", "--bucket", bucket, "--delete", "file://" + requestFile);
        } finally {
            Files.deleteIfExists(requestFile);
        }
    }

    private static String jsonString(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    @When("object attributes are requested via AWS CLI for {string}")
    public void objectAttributesRequestedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("get-object-attributes", "--bucket", currentBucket, "--key", key,
            "--object-attributes", "StorageClass");
    }

    // ── Then steps ──

    @Then("the versions response contains object {string}")
    public void versionsResponseContainsObject(String key) throws Exception {
        assertEquals(0, exitCode, "list-object-versions should succeed. Output: " + stdout);
        var versions = JsonMapper.builder().build().readTree(stdout).path("Versions");
        assertTrue(versions.isArray(), "ListObjectVersions should return a Versions array: " + stdout);
        boolean found = false;
        for (var version : versions) {
            if (key.equals(version.path("Key").asText())) {
                found = true;
                break;
            }
        }
        assertTrue(found, "ListObjectVersions must expose current key " + key + ": " + stdout);
    }

    @Then("the version listing contains exactly one version and no delete markers")
    public void versionListingContainsOneCurrentVersionAndNoDeleteMarkers() throws Exception {
        assertEquals(0, exitCode, "list-object-versions should succeed. Output: " + stdout);
        var result = JsonMapper.builder().build().readTree(stdout);
        var versions = result.path("Versions");
        assertTrue(versions.isArray(), "ListObjectVersions should return a Versions array: " + stdout);
        assertEquals(1, versions.size(), "The unversioned backend must not imply retained history: " + stdout);
        var deleteMarkers = result.path("DeleteMarkers");
        assertTrue(deleteMarkers.isMissingNode() || deleteMarkers.isNull()
                || (deleteMarkers.isArray() && deleteMarkers.isEmpty()),
            "The unversioned backend must not imply delete-marker history: " + stdout);
    }

    @Then("the response status is {int}")
    public void responseStatusIs(int expectedStatus) {
        // AWS CLI returns 0 for success (200/204), non-zero for failure
        if (expectedStatus == 200 || expectedStatus == 204) {
            assertEquals(0, exitCode, "Expected AWS CLI success (exit 0). Output: " + stdout);
        } else {
            assertNotEquals(0, exitCode, "Expected AWS CLI failure (exit non-zero)");
        }
    }

    @Then("AWS CLI PutObject response has no VersionId")
    public void awsCliPutObjectResponseHasNoVersionId() throws Exception {
        assertEquals(0, exitCode, "PutObject should succeed. Output: " + stdout);
        var response = JsonMapper.builder().build().readTree(stdout);
        assertFalse(response.has("VersionId"),
            "Versioning-disabled PutObject response must omit VersionId: " + stdout);
    }

    @Then("the S3 error code is {string}")
    public void s3ErrorCodeIs(String expectedCode) {
        assertNotEquals(0, exitCode, "AWS CLI must report the requested S3 error code as a failure");
        assertTrue(stdout.contains("(" + expectedCode + ")"),
            "Expected AWS CLI to report S3 error code " + expectedCode + ": " + stdout);
    }

    @Then("the content is {string}")
    public void contentIs(String expectedContent) {
        assertEquals(expectedContent, retrievedContent);
    }

    @Then("the object appears in the object list")
    public void objectAppearsInList() throws Exception {
        runAws("list-objects", "--bucket", currentBucket);
        assertEquals(0, exitCode, "list-objects should succeed. Output: " + stdout);
        assertTrue(stdout.contains(currentKey), "Object key should appear in list-objects output: " + stdout);
    }

    @Then("the object no longer appears in the object list")
    public void objectNoLongerAppears() throws Exception {
        runAws("list-objects", "--bucket", currentBucket);
        assertEquals(0, exitCode, "list-objects should succeed. Output: " + stdout);
        assertFalse(stdout.contains(currentKey), "Object key should not appear in list-objects output: " + stdout);
    }

    @Then("the AWS CLI output contains object {string}")
    public void awsCliOutputContainsObject(String key) {
        assertTrue(stdout.contains(key), "AWS CLI output should contain object key '" + key + "': " + stdout);
    }

    @Then("the AWS CLI object listing reports size {int} for key {string}")
    public void awsCliObjectListingReportsSizeForKey(int expectedSize, String key) {
        assertEquals(0, exitCode, "list-objects should succeed. Output: " + stdout);
        var keyField = String.format("\"Key\": \"%s\"", key);
        var sizeField = String.format("\"Size\": %d", expectedSize);
        assertTrue(stdout.contains(keyField), "ListObjects should include key '" + key + "': " + stdout);
        assertTrue(stdout.contains(sizeField),
            "ListObjects should report size " + expectedSize + " for key '" + key + "': " + stdout);
    }

    @Then("the AWS CLI output contains bucket {string}")
    public void awsCliOutputContainsBucket(String bucket) {
        assertTrue(stdout.contains(bucket), "AWS CLI output should contain bucket '" + bucket + "': " + stdout);
    }

    @Then("the AWS CLI output does not contain bucket {string}")
    public void awsCliOutputDoesNotContainBucket(String bucket) {
        assertFalse(stdout.contains(bucket), "AWS CLI output should not contain bucket '" + bucket + "': " + stdout);
    }

    @Then("the AWS CLI output contains {string}")
    public void awsCliOutputContains(String expected) {
        assertTrue(stdout.contains(expected), "AWS CLI output should contain '" + expected + "': " + stdout);
    }

    @Then("the AWS CLI bucket location contains {string}")
    public void awsCliBucketLocationContains(String expected) {
        assertEquals(0, exitCode, "get-bucket-location should succeed. Output: " + stdout);
        assertTrue(stdout.contains(expected), "Bucket location should contain '" + expected + "': " + stdout);
    }

    @Then("the AWS CLI bucket versioning contains status {string}")
    public void awsCliBucketVersioningContainsStatus(String status) {
        assertEquals(0, exitCode, "get-bucket-versioning should succeed. Output: " + stdout);
        assertTrue(stdout.contains("\"Status\": \"" + status + "\"")
                || (stdout.contains("Status") && stdout.contains(status)),
            "Bucket versioning should contain status '" + status + "': " + stdout);
    }

    @Then("bucket {string} does not appear in the bucket list")
    public void bucketDoesNotAppearInBucketList(String bucket) throws Exception {
        runAws("list-buckets");
        assertEquals(0, exitCode, "list-buckets should succeed. Output: " + stdout);
        assertFalse(stdout.contains(bucket), "Bucket should not appear in list-buckets output: " + stdout);
    }

    @Then("the AWS CLI output does not contain object {string}")
    public void awsCliOutputDoesNotContainObject(String key) {
        assertFalse(stdout.contains(key), "AWS CLI output should not contain object key '" + key + "': " + stdout);
    }

    @Then("the DeleteObjects response contains error {string} for key {string} and version {string}")
    public void deleteObjectsResponseContainsVersionError(String code, String key, String versionId) throws Exception {
        assertEquals(0, exitCode, "delete-objects should return per-key errors with exit 0. Output: " + stdout);
        var errors = JsonMapper.builder().build().readTree(stdout).path("Errors");
        assertTrue(errors.isArray(), "DeleteObjects response should contain an Errors array: " + stdout);
        assertTrue(errors.toString().contains("\"Code\":\"" + code + "\""), stdout);
        assertTrue(errors.toString().contains("\"Key\":\"" + key + "\""), stdout);
        assertTrue(errors.toString().contains("\"VersionId\":\"" + versionId + "\""), stdout);
        if (deleteObjectsQuiet) {
            assertFalse(stdout.contains("\"Deleted\""), "Quiet=true must suppress successful entries: " + stdout);
        }
    }

    @Then("the DeleteObjects response includes successful deletion for key {string}")
    public void deleteObjectsResponseIncludesSuccessfulDeletion(String key) throws Exception {
        assertEquals(0, exitCode, "delete-objects should return a per-key result. Output: " + stdout);
        var deleted = JsonMapper.builder().build().readTree(stdout).path("Deleted");
        assertTrue(deleted.isArray(), "DeleteObjects response should include a Deleted array: " + stdout);
        boolean found = false;
        for (var entry : deleted) {
            if (key.equals(entry.path("Key").asText())) {
                found = true;
                break;
            }
        }
        assertTrue(found, "DeleteObjects response should report successful deletion for key " + key + ": " + stdout);
    }

    @Then("the DeleteObjects response reports each requested key only when Quiet is false")
    public void deleteObjectsResponseAppliesQuiet(DataTable table) {
        assertEquals(0, exitCode, "delete-objects should succeed. Output: " + stdout);
        for (var key : table.asList()) {
            assertEquals(!deleteObjectsQuiet, stdout.contains(key),
                "DeleteObjects response must " + (deleteObjectsQuiet ? "suppress" : "report") + " key " + key
                    + ": " + stdout);
        }
    }

    @Then("object {string} does not appear in the object list for bucket {string}")
    public void objectDoesNotAppearInObjectListForBucket(String key, String bucket) throws Exception {
        runAws("list-objects", "--bucket", bucket);
        assertEquals(0, exitCode, "list-objects should succeed. Output: " + stdout);
        assertFalse(stdout.contains(key), "Object key should not appear in list-objects output: " + stdout);
    }

    @Then("object {string} does not appear in the object list")
    public void objectDoesNotAppearInObjectList(String key) throws Exception {
        runAws("list-objects", "--bucket", currentBucket);
        assertEquals(0, exitCode, "list-objects should succeed. Output: " + stdout);
        assertFalse(stdout.contains(key), "Object key should not appear in list-objects output: " + stdout);
    }

    @Then("the AWS CLI object attributes include storage class {string}")
    public void awsCliObjectAttributesIncludeStorageClass(String storageClass) {
        assertEquals(0, exitCode, "get-object-attributes should succeed. Output: " + stdout);
        assertTrue(stdout.contains("\"StorageClass\": \"" + storageClass + "\"")
                || (stdout.contains("StorageClass") && stdout.contains(storageClass)),
            "Object attributes should include storage class '" + storageClass + "': " + stdout);
    }

    // ── Metadata / ACL / Tagging steps ──

    @When("bucket ACL {string} is applied via AWS CLI to {string}")
    public void bucketAclAppliedViaAwsCli(String acl, String bucket) throws Exception {
        currentBucket = bucket;
        runAws("put-bucket-acl", "--bucket", bucket, "--acl", acl);
    }

    @When("bucket ACL is requested via AWS CLI for {string}")
    public void bucketAclRequestedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("get-bucket-acl", "--bucket", bucket);
    }

    @When("object ACL {string} is applied via AWS CLI to {string}")
    public void objectAclAppliedViaAwsCli(String acl, String key) throws Exception {
        currentKey = key;
        runAws("put-object-acl", "--bucket", currentBucket, "--key", key, "--acl", acl);
    }

    @When("object ACL is requested via AWS CLI for {string}")
    public void objectAclRequestedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("get-object-acl", "--bucket", currentBucket, "--key", key);
    }

    @When("bucket tag {string} = {string} is applied via AWS CLI to {string}")
    public void bucketTagAppliedViaAwsCli(String k, String v, String bucket) throws Exception {
        currentBucket = bucket;
        runAws("put-bucket-tagging", "--bucket", bucket, "--tagging",
            "TagSet=[{Key=" + k + ",Value=" + v + "}]");
    }

    @When("bucket tags are requested via AWS CLI for {string}")
    public void bucketTagsRequestedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("get-bucket-tagging", "--bucket", bucket);
    }

    @When("bucket tags are deleted via AWS CLI for {string}")
    public void bucketTagsDeletedViaAwsCli(String bucket) throws Exception {
        currentBucket = bucket;
        runAws("delete-bucket-tagging", "--bucket", bucket);
    }

    @Then("the AWS CLI bucket tag set contains exactly {string} = {string}")
    public void awsCliBucketTagSetContainsExactly(String expectedKey, String expectedValue) throws Exception {
        assertEquals(0, exitCode, "get-bucket-tagging should succeed. Output: " + stdout);
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), "GetBucketTagging should return a TagSet array: " + stdout);
        assertEquals(1, tagSet.size(), "GetBucketTagging should return exactly one tag: " + stdout);
        assertEquals(expectedKey, tagSet.get(0).path("Key").asText(), stdout);
        assertEquals(expectedValue, tagSet.get(0).path("Value").asText(), stdout);
    }

    @Then("the AWS CLI bucket tag set is empty")
    public void awsCliBucketTagSetIsEmpty() throws Exception {
        assertEquals(0, exitCode, "get-bucket-tagging should succeed. Output: " + stdout);
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), "GetBucketTagging should return a TagSet array: " + stdout);
        assertEquals(0, tagSet.size(), "DeleteBucketTagging should clear all tags: " + stdout);
    }

    @When("object tag {string} = {string} is applied via AWS CLI to {string}")
    public void objectTagAppliedViaAwsCli(String k, String v, String key) throws Exception {
        currentKey = key;
        runAws("put-object-tagging", "--bucket", currentBucket, "--key", key,
            "--tagging", "TagSet=[{Key=" + k + ",Value=" + v + "}]");
    }

    @When("object tags are requested via AWS CLI for {string}")
    public void objectTagsRequestedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("get-object-tagging", "--bucket", currentBucket, "--key", key);
    }

    @When("object tags are deleted via AWS CLI for {string}")
    public void objectTagsDeletedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("delete-object-tagging", "--bucket", currentBucket, "--key", key);
    }

    @Then("the AWS CLI object tag set contains exactly {string} = {string}")
    public void awsCliObjectTagSetContainsExactly(String expectedKey, String expectedValue) throws Exception {
        assertEquals(0, exitCode, "get-object-tagging should succeed. Output: " + stdout);
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging should return a TagSet array: " + stdout);
        assertEquals(1, tagSet.size(), "GetObjectTagging should return exactly one tag: " + stdout);
        assertEquals(expectedKey, tagSet.get(0).path("Key").asText(), stdout);
        assertEquals(expectedValue, tagSet.get(0).path("Value").asText(), stdout);
    }

    @Then("the AWS CLI object tag set is empty")
    public void awsCliObjectTagSetIsEmpty() throws Exception {
        assertEquals(0, exitCode, "get-object-tagging should succeed. Output: " + stdout);
        var tagSet = JsonMapper.builder().build().readTree(stdout).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging should return a TagSet array: " + stdout);
        assertEquals(0, tagSet.size(), "DeleteObjectTagging should clear all tags: " + stdout);
    }

    @When("object attributes are requested via AWS CLI for {string} including ETag and ObjectSize")
    public void objectAttributesWithEtagAndSizeRequestedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("get-object-attributes", "--bucket", currentBucket, "--key", key,
            "--object-attributes", "ETag", "ObjectSize");
    }

    @Then("the AWS CLI object attributes report ETag {string} and ObjectSize {int}")
    public void awsCliObjectAttributesReportEtagAndSize(String expectedHexEtag, int expectedSize) throws Exception {
        assertEquals(0, exitCode, "get-object-attributes should succeed. Output: " + stdout);
        var attributes = JsonMapper.builder().build().readTree(stdout);
        assertEquals("\"" + expectedHexEtag + "\"", attributes.path("ETag").asText(),
            "GetObjectAttributes must report the actual quoted ETag: " + stdout);
        assertEquals(expectedSize, attributes.path("ObjectSize").asInt(-1),
            "GetObjectAttributes must report exact object byte size: " + stdout);
    }

    // ── Multipart upload steps ──

    @When("a multipart upload is initiated via AWS CLI for {string}")
    public void multipartUploadInitiatedViaAwsCli(String key) throws Exception {
        currentKey = key;
        runAws("create-multipart-upload", "--bucket", currentBucket, "--key", key);
        var m = Pattern.compile("\"UploadId\"\\s*:\\s*\"([^\"]+)\"").matcher(stdout);
        if (m.find()) {
            currentUploadId = m.group(1);
        }
    }

    @When("part {int} is uploaded via AWS CLI with content {string}")
    public void partUploadedViaAwsCli(int partNumber, String content) throws Exception {
        var tmpFile = writeTempFile(content);
        runAws("upload-part", "--bucket", currentBucket, "--key", currentKey,
            "--part-number", String.valueOf(partNumber),
            "--upload-id", currentUploadId,
            "--body", tmpFile.toString());
        Files.deleteIfExists(tmpFile);
        // Extract ETag from JSON response — handles JSON-escaped values like \"placeholder-etag\"
        var m = Pattern.compile("\"ETag\"\\s*:\\s*\"((?:[^\"\\\\]|\\\\.)*)\"")
            .matcher(stdout);
        if (m.find()) {
            currentPartETag = m.group(1);
        } else {
            currentPartETag = "placeholder";
        }
    }

    @When("the parts are listed via AWS CLI")
    public void partsListedViaAwsCli() throws Exception {
        runAws("list-parts", "--bucket", currentBucket, "--key", currentKey,
            "--upload-id", currentUploadId);
    }

    @When("the multipart upload is completed via AWS CLI")
    public void multipartUploadCompletedViaAwsCli() throws Exception {
        // Build parts JSON; server does not validate ETag so any valid JSON payload succeeds.
        var etag = currentPartETag != null ? currentPartETag : "placeholder";
        runAws("complete-multipart-upload", "--bucket", currentBucket, "--key", currentKey,
            "--upload-id", currentUploadId,
            "--multipart-upload",
            "{\"Parts\":[{\"PartNumber\":1,\"ETag\":\"" + etag + "\"}]}");
    }

    @When("the multipart upload is aborted via AWS CLI")
    public void multipartUploadAbortedViaAwsCli() throws Exception {
        runAws("abort-multipart-upload", "--bucket", currentBucket, "--key", currentKey,
            "--upload-id", currentUploadId);
    }

    @When("the multipart uploads are listed via AWS CLI")
    public void multipartUploadsListedViaAwsCli() throws Exception {
        runAws("list-multipart-uploads", "--bucket", currentBucket);
    }

    @Then("the AWS CLI output contains an upload ID")
    public void awsCliOutputContainsUploadId() {
        assertTrue(stdout.contains("UploadId"),
            "AWS CLI output should contain UploadId. Output: " + stdout);
    }

    @Then("the AWS CLI output contains an ETag")
    public void awsCliOutputContainsETag() {
        assertTrue(stdout.contains("ETag"),
            "AWS CLI output should contain ETag. Output: " + stdout);
    }

    // ── Checksum header step definitions ──

    @When("the object is stored via AWS CLI with checksum algorithm {string}")
    public void objectStoredViaAwsCliWithChecksumAlgorithm(String algorithm) throws Exception {
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", currentBucket, "--key", currentKey,
            "--body", body.toString(), "--checksum-algorithm", algorithm);
        Files.deleteIfExists(body);
    }

    @When("the object is stored via AWS CLI with content-md5 {string}")
    public void objectStoredViaAwsCliWithContentMd5(String md5Value) throws Exception {
        var body = writeTempFile(currentContent);
        runAws("put-object", "--bucket", currentBucket, "--key", currentKey,
            "--body", body.toString(), "--content-md5", md5Value);
        Files.deleteIfExists(body);
    }

    @When("the object is overwritten via AWS CLI with content {string} and content-md5 {string}")
    public void objectOverwrittenViaAwsCliWithContentMd5(String content, String md5Value) throws Exception {
        currentContent = content;
        objectStoredViaAwsCliWithContentMd5(md5Value);
    }

    @Then("HEAD response contains header {string}")
    public void headResponseContainsHeader(String headerName) throws Exception {
        runAws("head-object", "--bucket", currentBucket, "--key", currentKey);
        assertEquals(0, exitCode, "HEAD should succeed");
        assertTrue(stdout.contains(headerName), "HEAD response should contain header '" + headerName + "'");
    }

    @Then("HEAD response contains header {string} with value {string}")
    public void headResponseContainsHeaderWithValue(String headerName, String expectedValue) throws Exception {
        runAws("head-object", "--bucket", currentBucket, "--key", currentKey);
        assertEquals(0, exitCode, "HEAD should succeed");
        assertTrue(stdout.contains(headerName + " = " + expectedValue) || stdout.contains(headerName + ": " + expectedValue),
            "HEAD response should contain header '" + headerName + "' with value '" + expectedValue + "'");
    }

    private record AwsCliPreflight(boolean available, String reason) {
    }
}
