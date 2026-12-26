package com.example.magrathea.s3api.phase5awscli;

import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveBucketRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveMultipartUploadRepository;
import com.example.magrathea.objectstorage.repository.storageengine.adapter.StorageEngineReactiveS3ObjectRepository;
import com.example.magrathea.s3api.adapter.web.S3BucketConfigHandler;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import org.junit.jupiter.api.Assumptions;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.core.env.Environment;
import org.springframework.boot.test.web.server.LocalServerPort;

import java.io.IOException;
import java.io.InputStream;
import java.io.StringReader;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import javax.xml.parsers.DocumentBuilderFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.regex.Pattern;
import org.xml.sax.InputSource;
import tools.jackson.databind.JsonNode;
import tools.jackson.databind.json.JsonMapper;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Step definitions for Phase 5 S3 semantic compatibility AWS CLI runner.
 *
 * <p>Covers the {@code @awscli-required} scenarios from
 * {@code phase-5-s3-semantic-compatibility.feature}:
 * <ul>
 *   <li>REQ-S3-002-A/B: multipart upload ETag validation via {@code aws s3api}</li>
 *   <li>REQ-S3-003-A through D: byte-range retrieval via Java {@link HttpClient}</li>
 *   <li>REQ-S3-004-A through F: conditional requests via Java {@link HttpClient}</li>
 *   <li>REQ-S3-006-B/C: object-tag persistence, readback, and deletion via {@code aws s3api}</li>
 *   <li>REQ-S3-006-E/F: storage-engine bucket-tag round trip and multi-tag replacement via {@code aws s3api}</li>
 *   <li>REQ-S3-007-A/B: initial bucket versioning state and configuration-only PUT behavior via {@code aws s3api}</li>
 *   <li>REQ-S3-007-C: absent and configured object-lock configuration responses via {@code aws s3api}</li>
 *   <li>REQ-S3-007-D/E: absent/configured lifecycle responses via {@code aws s3api}</li>
 *   <li>REQ-S3-009-A through K: CORS configuration and browser HTTP behavior using the shared requirements</li>
 *   <li>REQ-S3-010: bounded ListObjectsV2 pages, continuation-token resumption, and invalid-token errors</li>
 *   <li>REQ-S3-011: storage-engine GetObjectAttributes ETag and ObjectSize via {@code aws s3api}</li>
 *   <li>REQ-S3-012: storage-engine GetObjectAttributes StorageClass via {@code aws s3api}</li>
 *   <li>REQ-S3-013/014: GetObjectAttributes missing-key and missing-bucket errors via {@code aws s3api}</li>
 * </ul>
 *
 * <p>AWS CLI availability is checked at class-load time. All scenarios are skipped
 * (via JUnit {@link Assumptions}) if the {@code aws} binary is not on {@code PATH}.
 *
 * <p>Bucket creation and object uploads use {@code aws s3api}. Range requests and
 * conditional requests use Java's built-in {@link HttpClient} so that precise HTTP
 * status codes (206, 304, 412, 416) and response headers (Content-Range, ETag) are
 * inspected without relying on AWS CLI error-message parsing.
 */
public class Phase5S3SemanticCompatibilityAwsCliSteps {

    private static final Pattern QUOTED_MD5_ETAG = Pattern.compile("\\\"[0-9a-f]{32}\\\"");
    private static final Pattern AWS_HTTP_STATUS = Pattern.compile(
        "(?:HTTPStatusCode|status_code)[^0-9]{0,12}([0-9]{3})|HTTP/\\d\\.\\d\\\"\\s+([0-9]{3})");
    private static final long AWS_CLI_TIMEOUT_SECONDS = 30;
    private static final JsonMapper JSON = new JsonMapper();
    private static final AwsCliPreflight AWS_CLI_PREFLIGHT = checkAwsCliPreflight();

    // ── Spring-injected fields ─────────────────────────────────────────────────

    @LocalServerPort
    private int port;

    @Autowired
    private Environment environment;

    @Autowired
    private ObjectProvider<StorageEngineReactiveBucketRepository> bucketRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveS3ObjectRepository> objectRepository;

    @Autowired
    private ObjectProvider<StorageEngineReactiveMultipartUploadRepository> multipartRepository;

    @Autowired
    private ObjectProvider<S3BucketConfigHandler> bucketConfigHandler;

    // ── Per-scenario state ─────────────────────────────────────────────────────

    /** Current bucket name set by {@code bucket "X" exists}. */
    private String bucket;

    /** Current object key set by {@code an object key "X"} or setup steps. */
    private String objectKey;

    /** Object body prepared by the shared configuration-only versioning scenario. */
    private String objectContent;

    /** Multipart upload ID parsed from {@code create-multipart-upload} response. */
    private String uploadId;

    /** HTTP status code of the last significant operation. */
    private int lastStatusCode = -1;
    private int lastCommandExitCode = -1;

    /** Response body bytes of the last significant operation. */
    private byte[] lastBody = new byte[0];

    /** Content-Range header value from the last range GET, or {@code null}. */
    private String lastContentRange;

    /** Headers captured from the last raw HTTP request. */
    private java.net.http.HttpHeaders lastHttpHeaders;

    /** ETag from the last {@code upload-part} response (quoted MD5 hex string). */
    private String lastPartEtag;

    /** ETag from the last {@code complete-multipart-upload} response. */
    private String lastCompleteEtag;
    private String lastPutEtag;
    private int concurrentConditionalWinnerStatus = -1;
    private int concurrentConditionalLoserStatus = -1;
    private String concurrentConditionalLoserResponse;
    private String concurrentConditionalWinnerBody;

    /** Pagination state captured from ListObjectsV2 across the shared two-page scenario. */
    private int listMaxKeys;
    private String capturedContinuationToken;
    private String previousContinuationToken;

    /** Part ETags keyed by part number, accumulated during multipart scenario. */
    private final Map<Integer, String> partEtags = new LinkedHashMap<>();

    /** Expected CORS rule captured from the shared Gherkin table. */
    private Map<String, String> configuredCorsRule = Map.of();
    private List<Map<String, String>> configuredCorsRules = List.of();

    /** Named ETag values saved via {@code the PutObject ETag for "X" is saved as "Y"}. */
    private final Map<String, String> savedEtags = new HashMap<>();

    /** ETag per object key, populated during object upload setup steps. */
    private final Map<String, String> etagsByObjectKey = new HashMap<>();

    /** Reusable Java HTTP client — follows no redirects so 304/412/416 are returned as-is. */
    private final HttpClient httpClient = HttpClient.newBuilder()
        .followRedirects(HttpClient.Redirect.NEVER)
        .build();

    // ── Lifecycle ──────────────────────────────────────────────────────────────

    @Before
    public void resetStateAndCheckAwsCli() throws IOException {
        Assumptions.assumeTrue(AWS_CLI_PREFLIGHT.available(), AWS_CLI_PREFLIGHT.reason());
        bucket = null;
        objectKey = null;
        objectContent = null;
        uploadId = null;
        lastStatusCode = -1;
        lastCommandExitCode = -1;
        lastBody = new byte[0];
        lastContentRange = null;
        lastHttpHeaders = null;
        lastPartEtag = null;
        lastCompleteEtag = null;
        lastPutEtag = null;
        concurrentConditionalWinnerStatus = -1;
        concurrentConditionalLoserStatus = -1;
        concurrentConditionalLoserResponse = null;
        concurrentConditionalWinnerBody = null;
        listMaxKeys = 0;
        capturedContinuationToken = null;
        previousContinuationToken = null;
        partEtags.clear();
        configuredCorsRule = Map.of();
        configuredCorsRules = List.of();
        savedEtags.clear();
        etagsByObjectKey.clear();
        bucketRepository.ifAvailable(StorageEngineReactiveBucketRepository::reset);
        objectRepository.ifAvailable(StorageEngineReactiveS3ObjectRepository::reset);
        multipartRepository.ifAvailable(StorageEngineReactiveMultipartUploadRepository::reset);
        bucketConfigHandler.ifAvailable(S3BucketConfigHandler::resetInMemoryConfigurations);
        clearPreviousRunnerChunks();
    }

    private void clearPreviousRunnerChunks() throws IOException {
        Path root = Path.of(environment.getRequiredProperty("storage.engine.filesystem.root"))
                .toAbsolutePath().normalize();
        Path ownedRoot = Path.of("target/storage-engine-it/phase5-awscli-current")
                .toAbsolutePath().normalize();
        if (!root.equals(ownedRoot)) return;
        assertFalse(Files.isSymbolicLink(root), "AWS CLI runner root must not be a symbolic link");
        Path nodes = root.resolve("nodes");
        Path node = nodes.resolve("node-001");
        Path chunks = node.resolve("chunks");
        assertFalse(Files.isSymbolicLink(nodes), "AWS CLI runner nodes directory must not be a symbolic link");
        assertFalse(Files.isSymbolicLink(node), "AWS CLI runner node directory must not be a symbolic link");
        assertFalse(Files.isSymbolicLink(chunks), "AWS CLI runner chunks directory must not be a symbolic link");
        if (!Files.isDirectory(chunks)) return;
        try (var entries = Files.list(chunks)) {
            for (Path entry : entries.toList()) {
                if (Files.isDirectory(entry)) {
                    throw new IOException("Unexpected nested directory in AWS CLI runner chunk store: " + entry);
                }
                Files.delete(entry);
            }
        }
    }

    // ── Setup steps ───────────────────────────────────────────────────────────

    @Given("the {string} test application uses Spring profile {string}, property {string} at {string}, and one filesystem node")
    public void storageEngineRunnerConfiguration(
            String runner, String profile, String rootProperty, String expectedRoot) {
        assertEquals("AWS CLI", runner);
        assertEquals("storage-engine", profile);
        assertEquals("storage.engine.filesystem.root", rootProperty);
        assertTrue(List.of(environment.getActiveProfiles()).contains(profile),
            "the selected validation application must activate the storage-engine profile");
        assertEquals(Path.of(expectedRoot).toAbsolutePath().normalize(),
            Path.of(environment.getRequiredProperty(rootProperty)).toAbsolutePath().normalize());
        assertEquals("1", environment.getRequiredProperty("storage.engine.filesystem.node-count"));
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

    /**
     * Creates the named S3 bucket via {@code aws s3api create-bucket}.
     * Stores the bucket name in scenario state for subsequent steps.
     */
    @Given("bucket {string} does not exist")
    public void bucketDoesNotExist(String bucketName) throws Exception {
        bucket = bucketName;
        AwsResult result = runAws("get-bucket-location", "--bucket", bucketName);
        assertNotEquals(0, result.exitCode(),
            "get-bucket-location should fail for the absent bucket");
        assertTrue(result.combined().contains("NoSuchBucket"), result.combined());
    }

    @Given("bucket {string} exists")
    public void bucketExists(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("create-bucket", "--bucket", bucketName);
        assertEquals(0, result.exitCode(),
            () -> "create-bucket should succeed: " + result.combined());
    }

    @When("ListObjectsV2 is requested for bucket {string} with max-keys {int}")
    public void listObjectsV2IsRequested(String bucketName, int maxKeys) throws Exception {
        bucket = bucketName;
        listMaxKeys = maxKeys;
        capturedContinuationToken = null;
        previousContinuationToken = null;
        AwsResult result = runAws("list-objects-v2", "--bucket", bucketName,
            "--max-keys", Integer.toString(maxKeys), "--no-paginate");
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(), () -> "list-objects-v2 should succeed: " + result.combined());
    }

    @When("ListObjectsV2 is requested for bucket {string} with prefix {string} and max-keys {int}")
    public void listObjectsV2IsRequestedWithPrefix(String bucketName, String prefix, int maxKeys) throws Exception {
        bucket = bucketName;
        listMaxKeys = maxKeys;
        capturedContinuationToken = null;
        previousContinuationToken = null;
        AwsResult result = runAws("list-objects-v2", "--bucket", bucketName,
            "--prefix", prefix, "--max-keys", Integer.toString(maxKeys), "--no-paginate");
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(), () -> "list-objects-v2 should succeed: " + result.combined());
    }

    @When("ListObjectsV2 is requested for bucket {string} with max-keys {int} and continuation token {string}")
    public void listObjectsV2IsRequestedWithToken(String bucketName, int maxKeys, String token) throws Exception {
        bucket = bucketName;
        listMaxKeys = maxKeys;
        capturedContinuationToken = null;
        previousContinuationToken = token;
        requestListObjectsV2WithToken(bucketName, maxKeys, token);
    }

    @Then("the ListObjectsV2 response uses S3 XML root {string} in namespace {string}")
    public void listObjectsV2ResponseUsesS3XmlRoot(String expectedRoot, String expectedNamespace) throws Exception {
        HttpRequest request = HttpRequest.newBuilder()
            .uri(URI.create("http://localhost:" + port + "/" + bucket
                + "?list-type=2&max-keys=" + listMaxKeys))
            .header("Accept", "application/xml")
            .GET()
            .build();
        HttpResponse<String> response = httpClient.send(request,
            HttpResponse.BodyHandlers.ofString(StandardCharsets.UTF_8));
        assertEquals(200, response.statusCode(), response.body());
        XmlRoot root = xmlRoot(response.body());
        assertEquals(expectedRoot, root.name(), response.body());
        assertEquals(expectedNamespace, root.namespace(), response.body());
    }

    @Then("the ListObjectsV2 response echoes prefix {string}")
    public void listObjectsV2ResponseEchoesPrefix(String prefix) throws Exception {
        JsonNode document = listObjectsV2Document();
        assertEquals(prefix, document.path("Prefix").asText(), document.toString());
    }

    @Then("the ListObjectsV2 response returns the stored ETag for key {string}")
    public void listObjectsV2ResponseReturnsStoredEtag(String key) throws Exception {
        String expectedEtag = etagsByObjectKey.get(key);
        assertNotNull(expectedEtag, "PutObject ETag should have been captured for " + key);
        JsonNode contents = listObjectsV2Document().path("Contents");
        assertTrue(contents.isArray(), "ListObjectsV2 response must contain a Contents array");
        JsonNode matchingObject = null;
        for (JsonNode content : contents) {
            if (key.equals(content.path("Key").asText())) {
                matchingObject = content;
                break;
            }
        }
        assertNotNull(matchingObject, "ListObjectsV2 response must include " + key);
        assertEquals(expectedEtag, matchingObject.path("ETag").asText(), matchingObject.toString());
    }

    @Then("the ListObjectsV2 response contains keys in order {string}, {string}")
    public void listObjectsV2ResponseContainsKeysInOrder(String firstKey, String secondKey) throws Exception {
        JsonNode contents = listObjectsV2Document().path("Contents");
        assertTrue(contents.isArray(), "ListObjectsV2 response must contain a Contents array");
        List<String> keys = new ArrayList<>();
        contents.forEach(entry -> keys.add(entry.path("Key").asText()));
        assertEquals(List.of(firstKey, secondKey), keys, listObjectsV2Document().toString());
    }

    @Then("the ListObjectsV2 response contains exactly key {string}")
    public void listObjectsV2ResponseContainsExactlyKey(String expectedKey) throws Exception {
        JsonNode contents = listObjectsV2Document().path("Contents");
        assertTrue(contents.isArray(), "ListObjectsV2 response must contain a Contents array");
        List<String> keys = new ArrayList<>();
        contents.forEach(entry -> keys.add(entry.path("Key").asText()));
        assertEquals(List.of(expectedKey), keys, listObjectsV2Document().toString());
    }

    @Then("the ListObjectsV2 response contains no object keys")
    public void listObjectsV2ResponseContainsNoObjectKeys() throws Exception {
        JsonNode contents = listObjectsV2Document().path("Contents");
        assertTrue(contents.isMissingNode() || contents.isNull() || (contents.isArray() && contents.isEmpty()),
            listObjectsV2Document().toString());
    }

    @Then("the ListObjectsV2 page reports key count {int} and max keys {int}")
    public void listObjectsV2PageReportsCounts(int keyCount, int maxKeys) throws Exception {
        JsonNode document = listObjectsV2Document();
        assertEquals(keyCount, document.path("KeyCount").asInt(), document.toString());
        assertEquals(maxKeys, document.path("MaxKeys").asInt(), document.toString());
    }

    @Then("the ListObjectsV2 page is complete and has no next continuation token")
    public void listObjectsV2PageIsCompleteWithoutNextToken() throws Exception {
        JsonNode document = listObjectsV2Document();
        assertFalse(document.path("IsTruncated").asBoolean(), document.toString());
        JsonNode nextToken = document.path("NextContinuationToken");
        assertTrue(nextToken.isMissingNode() || nextToken.isNull() || nextToken.asText().isBlank(),
            document.toString());
    }

    @Then("the ListObjectsV2 page is truncated and provides a next continuation token")
    public void listObjectsV2PageIsTruncatedAndProvidesToken() throws Exception {
        JsonNode document = listObjectsV2Document();
        assertTrue(document.path("IsTruncated").asBoolean(), document.toString());
        capturedContinuationToken = document.path("NextContinuationToken").asText();
        assertFalse(capturedContinuationToken.isBlank(),
            "truncated ListObjectsV2 response must include an opaque continuation token: " + document);
        assertFalse(capturedContinuationToken.contains("reports/2026-02.json"),
            "continuation token must not expose the last object key: " + document);
    }

    @When("the next ListObjectsV2 page is requested for bucket {string} using the captured continuation token")
    public void nextListObjectsV2PageIsRequested(String bucketName) throws Exception {
        requestNextListObjectsV2Page(bucketName, listMaxKeys);
    }

    @When("the next ListObjectsV2 page is requested for bucket {string} using the captured continuation token with max-keys {int}")
    public void nextListObjectsV2PageIsRequestedWithMaxKeys(String bucketName, int maxKeys) throws Exception {
        requestNextListObjectsV2Page(bucketName, maxKeys);
    }

    @When("the captured ListObjectsV2 continuation token is tampered and presented for bucket {string}")
    public void tamperedListObjectsV2ContinuationTokenIsPresented(String bucketName) throws Exception {
        assertEquals(bucket, bucketName, "continuation token must resume the same bucket listing");
        assertNotNull(capturedContinuationToken, "first page must capture NextContinuationToken");
        requestListObjectsV2WithToken(bucketName, 1, tamperLastTokenByte(capturedContinuationToken));
        assertNotEquals(0, lastCommandExitCode, "tampered continuation token must be rejected by S3");
    }

    @When("the captured ListObjectsV2 continuation token is presented for bucket {string} with prefix {string}")
    public void capturedListObjectsV2ContinuationTokenIsPresentedForListingContext(
            String bucketName, String prefix) throws Exception {
        assertNotNull(capturedContinuationToken, "first page must capture NextContinuationToken");
        AwsResult result = runAwsWithDebug("list-objects-v2", "--bucket", bucketName,
            "--prefix", prefix, "--max-keys", "1", "--continuation-token", capturedContinuationToken,
            "--no-paginate");
        lastCommandExitCode = result.exitCode();
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        assertNotEquals(0, result.exitCode(), "continuation token must not be reusable for another listing context");
    }

    private void requestNextListObjectsV2Page(String bucketName, int maxKeys) throws Exception {
        assertEquals(bucket, bucketName, "continuation token must resume the same bucket listing");
        assertNotNull(capturedContinuationToken, "first page must capture NextContinuationToken");
        previousContinuationToken = capturedContinuationToken;
        listMaxKeys = maxKeys;
        AwsResult result = runAws("list-objects-v2", "--bucket", bucketName,
            "--max-keys", Integer.toString(maxKeys),
            "--continuation-token", previousContinuationToken, "--no-paginate");
        lastCommandExitCode = result.exitCode();
        lastStatusCode = result.exitCode() == 0 ? 200 : awsHttpStatus(result.combined());
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(), () -> "continuation ListObjectsV2 should succeed: " + result.combined());
    }

    private void requestListObjectsV2WithToken(String bucketName, int maxKeys, String token) throws Exception {
        AwsResult result = runAwsWithDebug("list-objects-v2", "--bucket", bucketName,
            "--max-keys", Integer.toString(maxKeys), "--continuation-token", token, "--no-paginate");
        lastCommandExitCode = result.exitCode();
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        assertNotEquals(0, result.exitCode(), "invalid continuation token must be rejected by AWS CLI runner");
    }

    private static String tamperLastTokenByte(String token) {
        byte[] bytes = Base64.getUrlDecoder().decode(token);
        assertTrue(bytes.length > 32, "continuation token must contain a signed cursor payload");
        bytes[bytes.length - 1] ^= 0x01;
        return Base64.getUrlEncoder().withoutPadding().encodeToString(bytes);
    }

    @Then("the ListObjectsV2 page is complete and echoes the continuation token without another page token")
    public void listObjectsV2PageIsCompleteAndEchoesContinuationToken() throws Exception {
        JsonNode document = listObjectsV2Document();
        assertFalse(document.path("IsTruncated").asBoolean(), document.toString());
        assertEquals(previousContinuationToken, document.path("ContinuationToken").asText(), document.toString());
        JsonNode nextToken = document.path("NextContinuationToken");
        assertTrue(nextToken.isMissingNode() || nextToken.isNull() || nextToken.asText().isBlank(),
            document.toString());
    }

    private static XmlRoot xmlRoot(String xml) throws Exception {
        DocumentBuilderFactory factory = DocumentBuilderFactory.newInstance();
        factory.setNamespaceAware(true);
        factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
        factory.setXIncludeAware(false);
        factory.setExpandEntityReferences(false);
        var document = factory.newDocumentBuilder().parse(new InputSource(new StringReader(xml)));
        var root = document.getDocumentElement();
        return new XmlRoot(root.getLocalName() == null ? root.getNodeName() : root.getLocalName(),
            root.getNamespaceURI());
    }

    private record XmlRoot(String name, String namespace) {}

    private JsonNode listObjectsV2Document() throws IOException {
        JsonNode document = JSON.readTree(lastBody);
        assertTrue(document.isObject(), "AWS CLI ListObjectsV2 response must be a JSON object");
        return document;
    }

    @Given("an object with key {string} and content {string}")
    public void anObjectWithKeyAndContent(String key, String content) {
        objectKey = key;
        objectContent = content;
    }

    @When("DeleteBucket is requested for bucket {string}")
    public void deleteBucketIsRequested(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("delete-bucket", "--bucket", bucketName);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 204
            : result.combined().contains("BucketNotEmpty") ? 409 : -1;
    }

    @When("HeadBucket is requested for bucket {string}")
    public void headBucketIsRequested(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("head-bucket", "--bucket", bucketName);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200 : 404;
    }

    @When("bucket versioning is requested for {string}")
    public void bucketVersioningIsRequestedFor(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("get-bucket-versioning", "--bucket", bucketName);
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
    }

    @When("bucket versioning is enabled for {string}")
    public void bucketVersioningIsEnabledFor(String bucketName) throws Exception {
        this.bucket = bucketName;
        Path configurationFile = Files.createTempFile("phase5awscli-versioning-", ".json");
        try {
            Files.writeString(configurationFile, "{\"Status\":\"Enabled\"}", StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-versioning",
                "--bucket", bucketName,
                "--versioning-configuration", "file://" + configurationFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-versioning should succeed: " + result.combined());
        } finally {
            Files.deleteIfExists(configurationFile);
        }
    }

    @When("PutObjectLockConfiguration enables Object Lock on bucket {string} with {string} retention for {int} days")
    public void putObjectLockConfiguration(String bucketName, String mode, int days) throws Exception {
        this.bucket = bucketName;
        assertTrue(List.of("GOVERNANCE", "COMPLIANCE").contains(mode),
            "Object Lock retention mode must be a known S3 mode");
        Path configurationFile = Files.createTempFile("phase5awscli-object-lock-", ".json");
        try {
            String configuration = "{\"ObjectLockEnabled\":\"Enabled\",\"Rule\":{"
                + "\"DefaultRetention\":{\"Mode\":\"" + mode + "\",\"Days\":" + days + "}}}";
            Files.writeString(configurationFile, configuration, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object-lock-configuration",
                "--bucket", bucketName,
                "--object-lock-configuration", "file://" + configurationFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-object-lock-configuration should succeed: " + result.combined());
        } finally {
            Files.deleteIfExists(configurationFile);
        }
    }

    @When("the S3 API retrieves object lock configuration for bucket {string}")
    public void objectLockConfigurationIsRetrieved(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("get-object-lock-configuration", "--bucket", bucketName);
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200
            : result.combined().contains("ObjectLockConfigurationNotFoundError") ? 404 : -1;
    }

    @When("the object is stored via S3 API in bucket {string}")
    public void objectIsStoredViaS3ApiInBucket(String bucketName) throws Exception {
        this.bucket = bucketName;
        assertNotNull(objectKey, "object key should be prepared before PutObject");
        assertNotNull(objectContent, "object content should be prepared before PutObject");
        Path bodyFile = Files.createTempFile("phase5awscli-versioning-object-", ".txt");
        try {
            Files.writeString(bodyFile, objectContent, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object",
                "--bucket", bucketName,
                "--key", objectKey,
                "--body", bodyFile.toAbsolutePath().toString());
            lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
                .getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-object should succeed: " + result.combined());
        } finally {
            Files.deleteIfExists(bodyFile);
        }
    }

    @When("PutBucketLifecycleConfiguration is applied to bucket {string} with an enabled {string} expiration rule of {int} days")
    public void lifecycleConfigurationIsApplied(String bucketName, String prefix, int days) throws Exception {
        this.bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-lifecycle-", ".json");
        try {
            String configuration = "{\"Rules\":[{\"ID\":\"expire-tmp-objects\","
                + "\"Status\":\"Enabled\",\"Prefix\":\"" + prefix + "\","
                + "\"Expiration\":{\"Days\":" + days + "}}]}";
            Files.writeString(jsonFile, configuration, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-lifecycle-configuration",
                "--bucket", bucketName,
                "--lifecycle-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-lifecycle-configuration should succeed: " + result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("PutBucketWebsite is applied to bucket {string} with index suffix {string} and error key {string}")
    public void putBucketWebsite(String bucketName, String indexSuffix, String errorKey) throws Exception {
        bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-website-", ".json");
        try {
            Map<String, Object> configuration = Map.of(
                "IndexDocument", Map.of("Suffix", indexSuffix),
                "ErrorDocument", Map.of("Key", errorKey));
            Files.writeString(jsonFile, JSON.writeValueAsString(configuration), StandardCharsets.UTF_8);
            AwsResult result = runAwsWithDebug("put-bucket-website",
                "--bucket", bucketName,
                "--website-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastCommandExitCode = result.exitCode();
            lastStatusCode = awsHttpStatus(result.combined());
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-website should succeed: " + result.combined());
            assertEquals(200, lastStatusCode, result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("PutBucketWebsite is applied to bucket {string} with redirect host {string} and protocol {string}")
    public void putBucketWebsiteRedirect(String bucketName, String host, String protocol) throws Exception {
        bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-website-redirect-", ".json");
        try {
            Map<String, Object> configuration = Map.of(
                "RedirectAllRequestsTo", Map.of("HostName", host, "Protocol", protocol));
            Files.writeString(jsonFile, JSON.writeValueAsString(configuration), StandardCharsets.UTF_8);
            AwsResult result = runAwsWithDebug("put-bucket-website",
                "--bucket", bucketName,
                "--website-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastCommandExitCode = result.exitCode();
            lastStatusCode = awsHttpStatus(result.combined());
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-website redirect should succeed: " + result.combined());
            assertEquals(200, lastStatusCode, result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("GetBucketWebsite is requested for bucket {string}")
    public void getBucketWebsite(String bucketName) throws Exception {
        bucket = bucketName;
        AwsResult result = runAwsWithDebug("get-bucket-website", "--bucket", bucketName);
        lastCommandExitCode = result.exitCode();
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        if (result.exitCode() == 0) {
            assertEquals(200, lastStatusCode, result.combined());
        }
    }

    @Then("GetBucketWebsite returns index suffix {string} and error key {string}")
    public void bucketWebsiteReturnsDocumentPair(String indexSuffix, String errorKey) throws Exception {
        JsonNode document = JSON.readTree(lastBody);
        assertEquals(indexSuffix, document.path("IndexDocument").path("Suffix").asText(), document.toString());
        assertEquals(errorKey, document.path("ErrorDocument").path("Key").asText(), document.toString());
    }

    @Then("GetBucketWebsite returns redirect host {string} and protocol {string}")
    public void bucketWebsiteReturnsRedirect(String host, String protocol) throws Exception {
        JsonNode document = JSON.readTree(lastBody);
        assertEquals(host, document.path("RedirectAllRequestsTo").path("HostName").asText(), document.toString());
        assertEquals(protocol, document.path("RedirectAllRequestsTo").path("Protocol").asText(), document.toString());
    }

    @When("DeleteBucketWebsite is requested for bucket {string}")
    public void deleteBucketWebsite(String bucketName) throws Exception {
        bucket = bucketName;
        AwsResult result = runAwsWithDebug("delete-bucket-website", "--bucket", bucketName);
        lastCommandExitCode = result.exitCode();
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(),
            () -> "delete-bucket-website should succeed: " + result.combined());
        assertEquals(204, lastStatusCode, result.combined());
    }

    @When("legacy PutBucketLifecycle is applied to bucket {string} with an enabled {string} expiration rule of {int} days")
    public void legacyLifecycleConfigurationIsApplied(String bucketName, String prefix, int days) throws Exception {
        this.bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-legacy-lifecycle-", ".json");
        try {
            String configuration = "{\"Rules\":[{\"ID\":\"expire-tmp-objects\","
                + "\"Status\":\"Enabled\",\"Prefix\":\"" + prefix + "\","
                + "\"Expiration\":{\"Days\":" + days + "}}]}";
            Files.writeString(jsonFile, configuration, StandardCharsets.UTF_8);
            AwsResult result = runAwsWithDebug("put-bucket-lifecycle",
                "--bucket", bucketName,
                "--lifecycle-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = awsHttpStatus(result.combined());
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-lifecycle should succeed: " + result.combined());
            assertEquals(200, lastStatusCode, result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("the S3 API retrieves lifecycle configuration for bucket {string}")
    public void lifecycleConfigurationIsRetrieved(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("get-bucket-lifecycle-configuration", "--bucket", bucketName);
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined()).getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200
            : result.combined().contains("NoSuchLifecycleConfiguration") ? 404 : -1;
    }

    @When("GetBucketLifecycle is requested for bucket {string}")
    public void legacyGetBucketLifecycle(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAwsWithDebug("get-bucket-lifecycle", "--bucket", bucketName);
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(),
            () -> "get-bucket-lifecycle should succeed: " + result.combined());
        assertEquals(200, lastStatusCode, result.combined());
    }

    @When("DeleteBucketLifecycle is requested for bucket {string}")
    public void legacyDeleteBucketLifecycle(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAwsWithDebug("delete-bucket-lifecycle", "--bucket", bucketName);
        lastStatusCode = awsHttpStatus(result.combined());
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(),
            () -> "delete-bucket-lifecycle should succeed: " + result.combined());
        assertEquals(204, lastStatusCode, result.combined());
    }

    @Then("legacy GetBucketLifecycle returns exactly one enabled rule {string} for prefix {string} with expiration after {int} days")
    public void legacyLifecycleResponseContainsConfiguredRule(String id, String prefix, int days) throws Exception {
        JsonNode document = JSON.readTree(lastBody);
        JsonNode rules = document.path("Rules");
        assertTrue(rules.isArray(), "legacy AWS CLI lifecycle response must contain a Rules array");
        assertEquals(1, rules.size(), "legacy AWS CLI lifecycle response must contain exactly one rule");
        JsonNode rule = rules.get(0);
        assertEquals(id, rule.path("ID").asText());
        assertEquals("Enabled", rule.path("Status").asText());
        JsonNode actualPrefix = rule.path("Prefix");
        if (!actualPrefix.isTextual()) {
            actualPrefix = rule.path("Filter").path("Prefix");
        }
        assertTrue(actualPrefix.isTextual(),
            "legacy GetBucketLifecycle response must expose the selected prefix: " + document);
        assertEquals(prefix, actualPrefix.asText(), document.toString());
        assertEquals(days, rule.path("Expiration").path("Days").asInt(), document.toString());
    }

    @Then("the lifecycle response contains exactly one enabled rule {string} for prefix {string} with expiration after {int} days")
    public void lifecycleResponseContainsConfiguredRule(String id, String prefix, int days) throws Exception {
        JsonNode document = JSON.readTree(new String(lastBody, StandardCharsets.UTF_8));
        JsonNode rules = document.path("Rules");
        assertTrue(rules.isArray(), "AWS CLI lifecycle response must contain a Rules array");
        assertEquals(1, rules.size(), "AWS CLI lifecycle response must contain exactly one rule");
        JsonNode rule = rules.get(0);
        assertEquals(id, rule.path("ID").asText());
        assertEquals("Enabled", rule.path("Status").asText());
        JsonNode filterPrefix = rule.path("Filter").path("Prefix");
        assertTrue(filterPrefix.isString(),
            "AWS CLI lifecycle response must use the current Filter/Prefix representation: " + document);
        assertEquals(prefix, filterPrefix.asString());
        assertEquals(days, rule.path("Expiration").path("Days").asInt());
    }

    @Given("bucket {string} has this CORS rule already configured")
    @When("PutBucketCors is applied to bucket {string} with the following rule")
    public void putBucketCorsWithRule(String bucketName, DataTable table) throws Exception {
        this.bucket = bucketName;
        configuredCorsRule = Map.copyOf(table.asMap(String.class, String.class));
        configuredCorsRules = List.of(configuredCorsRule);
        putBucketCors(bucketName, List.of(configuredCorsRule), "phase5awscli-cors-");
    }

    @When("PutBucketCors is applied to bucket {string} with these ordered rules")
    public void putBucketCorsWithOrderedRules(String bucketName, DataTable table) throws Exception {
        this.bucket = bucketName;
        configuredCorsRules = table.asMaps(String.class, String.class).stream()
            .map(Map::copyOf)
            .toList();
        configuredCorsRule = configuredCorsRules.get(0);
        putBucketCors(bucketName, configuredCorsRules, "phase5awscli-cors-ordered-");
    }

    private void putBucketCors(String bucketName, List<Map<String, String>> rules, String tempPrefix) throws Exception {
        List<Map<String, Object>> jsonRules = rules.stream()
            .map(Phase5S3SemanticCompatibilityAwsCliSteps::corsRuleJson)
            .toList();
        Path jsonFile = Files.createTempFile(tempPrefix, ".json");
        try {
            Files.writeString(jsonFile, JSON.writeValueAsString(Map.of("CORSRules", jsonRules)),
                StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-cors", "--bucket", bucketName,
                "--cors-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    private static Map<String, Object> corsRuleJson(Map<String, String> rule) {
        var json = new LinkedHashMap<String, Object>();
        json.put("ID", rule.get("ID"));
        json.put("AllowedOrigins", commaSeparatedValues(rule.get("AllowedOrigins")));
        json.put("AllowedMethods", commaSeparatedValues(rule.get("AllowedMethods")));
        json.put("AllowedHeaders", commaSeparatedValues(rule.get("AllowedHeaders")));
        json.put("ExposeHeaders", commaSeparatedValues(rule.get("ExposeHeaders")));
        putMaxAgeSecondsIfPresent(json, rule);
        return json;
    }

    @When("PutBucketCors is attempted for bucket {string} with unsupported method {string}")
    public void putBucketCorsWithUnsupportedMethod(String bucketName, String method) throws Exception {
        var rule = new LinkedHashMap<String, Object>();
        rule.put("ID", configuredCorsRule.get("ID"));
        rule.put("AllowedOrigins", commaSeparatedValues(configuredCorsRule.get("AllowedOrigins")));
        rule.put("AllowedMethods", List.of(method));
        rule.put("AllowedHeaders", commaSeparatedValues(configuredCorsRule.get("AllowedHeaders")));
        rule.put("ExposeHeaders", commaSeparatedValues(configuredCorsRule.get("ExposeHeaders")));
        putMaxAgeSecondsIfPresent(rule, configuredCorsRule);
        Path jsonFile = Files.createTempFile("phase5awscli-cors-invalid-", ".json");
        try {
            Files.writeString(jsonFile, JSON.writeValueAsString(Map.of("CORSRules", List.of(rule))),
                StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-cors", "--bucket", bucketName,
                "--cors-configuration", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200
                : result.combined().contains("InvalidRequest") ? 400 : -1;
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("GetBucketCors is requested for bucket {string}")
    public void getBucketCors(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("get-bucket-cors", "--bucket", bucketName);
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200
            : result.combined().contains("NoSuchCORSConfiguration") ? 404 : -1;
    }

    @When("DeleteBucketCors is requested for bucket {string}")
    public void deleteBucketCors(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("delete-bucket-cors", "--bucket", bucketName);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 204 : -1;
    }

    @When("a browser preflight requests method {string} and header {string} for object {string} in bucket {string} from origin {string}")
    public void browserPreflightRequestsCorsPermission(String method, String header, String key,
                                                       String bucketName, String origin) {
        doHttpOptions(bucketName, key, origin, method, header);
    }

    @When("a browser GET requests object {string} in bucket {string} from origin {string}")
    public void browserGetsObjectWithCorsOrigin(String key, String bucketName, String origin) {
        doHttpGet(bucketName, key, Map.of("Origin", origin));
    }

    @Then("GetBucketCors returns exactly the configured CORS rule")
    public void getBucketCorsReturnsExactlyConfiguredRule() throws Exception {
        JsonNode rules = JSON.readTree(new String(lastBody, StandardCharsets.UTF_8)).path("CORSRules");
        assertTrue(rules.isArray(), "AWS CLI GetBucketCors response must contain a CORSRules array");
        assertEquals(1, rules.size(), "GetBucketCors must return exactly one CORS rule");
        assertCorsRule(rules.get(0), configuredCorsRule);
    }

    @Then("GetBucketCors returns exactly the configured CORS rules in order")
    public void getBucketCorsReturnsExactlyConfiguredRulesInOrder() throws Exception {
        JsonNode rules = JSON.readTree(new String(lastBody, StandardCharsets.UTF_8)).path("CORSRules");
        assertTrue(rules.isArray(), "AWS CLI GetBucketCors response must contain a CORSRules array");
        assertEquals(configuredCorsRules.size(), rules.size(), "GetBucketCors must preserve rule order and count");
        for (int i = 0; i < rules.size(); i++) {
            assertCorsRule(rules.get(i), configuredCorsRules.get(i));
        }
    }

    private static void assertCorsRule(JsonNode rule, Map<String, String> expected) {
        assertEquals(expected.get("ID"), rule.path("ID").asText());
        assertEquals(commaSeparatedValues(expected.get("AllowedOrigins")), jsonStringList(rule.path("AllowedOrigins")));
        assertEquals(commaSeparatedValues(expected.get("AllowedMethods")), jsonStringList(rule.path("AllowedMethods")));
        assertEquals(commaSeparatedValues(expected.get("AllowedHeaders")), jsonStringList(rule.path("AllowedHeaders")));
        assertEquals(commaSeparatedValues(expected.get("ExposeHeaders")), jsonStringList(rule.path("ExposeHeaders")));
        assertEquals(Integer.parseInt(expected.get("MaxAgeSeconds")), rule.path("MaxAgeSeconds").asInt());
    }

    private static void putMaxAgeSecondsIfPresent(Map<String, Object> json, Map<String, String> rule) {
        String maxAgeSeconds = rule.get("MaxAgeSeconds");
        if (maxAgeSeconds != null && !maxAgeSeconds.isBlank()) {
            json.put("MaxAgeSeconds", Integer.parseInt(maxAgeSeconds));
        }
    }

    private static List<String> commaSeparatedValues(String value) {
        return Arrays.stream(value.split(",")).map(String::trim).filter(part -> !part.isEmpty()).toList();
    }

    private static List<String> jsonStringList(JsonNode node) {
        assertTrue(node.isArray(), "expected a JSON array: " + node);
        var values = new ArrayList<String>();
        node.forEach(value -> values.add(value.asText()));
        return List.copyOf(values);
    }

    /**
     * Sets the current object key in scenario state for multipart upload steps.
     */
    @Given("an object key {string}")
    public void anObjectKey(String key) {
        this.objectKey = key;
    }

    /**
     * Uploads an object with a literal body string via {@code aws s3api put-object}.
     * Parses and stores the ETag from the response for later use by
     * {@code the PutObject ETag for "X" is saved as "Y"}.
     */
    @Given("object {string} is stored in bucket {string} with body {string}")
    public void objectIsStoredInBucketWithBody(String key, String bucketName, String body) throws Exception {
        this.bucket = bucketName;
        this.objectKey = key;
        Path tempFile = Files.createTempFile("phase5awscli-put-", ".bin");
        try {
            Files.writeString(tempFile, body, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object",
                "--bucket", bucketName,
                "--key", key,
                "--body", tempFile.toString());
            assertEquals(0, result.exitCode(),
                () -> "put-object should succeed: " + result.combined());
            lastStatusCode = 200;
            String etag = extractJsonStringValue(result.stdout(), "ETag");
            etagsByObjectKey.put(key, etag);
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @When("GetObjectAttributes requests ETag and ObjectSize for {string} in bucket {string} via {string}")
    public void getObjectAttributes(String key, String bucketName, String runner) throws Exception {
        assertEquals("AWS CLI", runner);
        bucket = bucketName;
        objectKey = key;
        AwsResult result = runAws("get-object-attributes", "--bucket", bucketName,
            "--key", key, "--object-attributes", "ETag", "ObjectSize");
        lastCommandExitCode = result.exitCode();
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        assertEquals(0, result.exitCode(),
            () -> "get-object-attributes should succeed: " + result.combined());
    }

    @When("GetObjectAttributes requests StorageClass for {string} in bucket {string} via {string}")
    public void getObjectAttributesStorageClass(String key, String bucketName, String runner) throws Exception {
        assertEquals("AWS CLI", runner);
        bucket = bucketName;
        objectKey = key;
        AwsResult result = runAws("get-object-attributes", "--bucket", bucketName,
            "--key", key, "--object-attributes", "StorageClass");
        lastCommandExitCode = result.exitCode();
        lastStatusCode = result.exitCode() == 0 ? 200
            : result.combined().contains("NoSuchKey") || result.combined().contains("NoSuchBucket") ? 404 : -1;
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
    }

    @Then("GetObjectAttributes returns StorageClass {string} via {string}")
    public void getObjectAttributesReturnsStorageClass(String expectedStorageClass, String runner) throws Exception {
        assertEquals("AWS CLI", runner);
        JsonNode response = JSON.readTree(lastBody);
        assertEquals(expectedStorageClass, response.path("StorageClass").asText(), response.toString());
    }

    @Then("GetObjectAttributes returns ETag {string} and ObjectSize {int} via {string}")
    public void getObjectAttributesReturnsEtagAndSize(String expectedEtag, int expectedSize, String runner)
            throws Exception {
        assertEquals("AWS CLI", runner);
        JsonNode response = JSON.readTree(lastBody);
        assertEquals('"' + expectedEtag + '"', response.path("ETag").asText(), response.toString());
        assertTrue(response.path("ObjectSize").isIntegralNumber(), response.toString());
        assertEquals(expectedSize, response.path("ObjectSize").asInt(), response.toString());
    }

    @Then("GetObjectAttributes ETag matches the saved PutObject ETag {string} via {string}")
    public void getObjectAttributesEtagMatchesPutObjectEtag(String savedName, String runner) throws Exception {
        assertEquals("AWS CLI", runner);
        String expectedEtag = savedEtags.get(savedName);
        assertNotNull(expectedEtag, "the PutObject ETag should be saved under " + savedName);
        JsonNode response = JSON.readTree(lastBody);
        assertEquals(expectedEtag, response.path("ETag").asText(), response.toString());
    }

    @When("PutBucketTagging stores tag {string} = {string} on bucket {string}")
    public void bucketTagIsStored(String key, String value, String bucketName) throws Exception {
        this.bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-bucket-tagging-", ".json");
        try {
            String configuration = JSON.writeValueAsString(Map.of(
                "TagSet", List.of(Map.of("Key", key, "Value", value))));
            Files.writeString(jsonFile, configuration, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-tagging", "--bucket", bucketName,
                "--tagging", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-tagging should succeed: " + result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("the maximum S3 bucket-tag set with 50 tags, a 128-character key, and a 256-character value is applied to bucket {string}")
    public void maximumBucketTagSetIsApplied(String bucketName) throws Exception {
        applyBucketTagSet(bucketName, maximumBucketTagSet());
    }

    @When("PutBucketTagging exceeds the {string} bucket-tag limit on bucket {string} using size {int} and Unicode character {string}")
    public void bucketTaggingExceedsLimit(String limit, String bucketName, int size, String character) throws Exception {
        applyBucketTagSet(bucketName, overLimitBucketTagSet(limit, size, character));
    }

    private void applyBucketTagSet(String bucketName, List<Map<String, String>> tags) throws Exception {
        bucket = bucketName;
        Path taggingFile = Files.createTempFile("phase5awscli-bucket-tags-limits-", ".json");
        try {
            Files.writeString(taggingFile,
                JSON.writeValueAsString(Map.of("TagSet", tags)), StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-tagging",
                "--bucket", bucketName,
                "--tagging", "file://" + taggingFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        } finally {
            Files.deleteIfExists(taggingFile);
        }
    }

    @When("PutBucketTagging replaces bucket {string} with this complete tag set:")
    public void bucketTagSetIsReplaced(String bucketName, DataTable tags) throws Exception {
        this.bucket = bucketName;
        Path jsonFile = Files.createTempFile("phase5awscli-bucket-tagging-", ".json");
        try {
            String configuration = JSON.writeValueAsString(Map.of(
                "TagSet", tags.asMaps(String.class, String.class)));
            Files.writeString(jsonFile, configuration, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-bucket-tagging", "--bucket", bucketName,
                "--tagging", "file://" + jsonFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            assertEquals(0, result.exitCode(),
                () -> "put-bucket-tagging should replace the complete tag set: " + result.combined());
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    @When("GetBucketTagging reads bucket {string}")
    public void bucketTagsAreRead(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("get-bucket-tagging", "--bucket", bucketName);
        lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
            .getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200
            : result.combined().contains("NoSuchTagSet") ? 404 : -1;
    }

    @When("DeleteBucketTagging deletes tags from bucket {string}")
    public void bucketTagsAreDeleted(String bucketName) throws Exception {
        this.bucket = bucketName;
        AwsResult result = runAws("delete-bucket-tagging", "--bucket", bucketName);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 204 : -1;
        assertEquals(0, result.exitCode(),
            () -> "delete-bucket-tagging should succeed: " + result.combined());
    }

    @When("the following tag set is applied to object {string} in bucket {string} via PutObjectTagging")
    public void tagSetIsAppliedToObject(String key, String bucketName, DataTable tags) throws Exception {
        bucket = bucketName;
        objectKey = key;
        List<Map<String, String>> tagSet = tags.asMaps(String.class, String.class);
        Path taggingFile = Files.createTempFile("phase5awscli-object-tags-", ".json");
        try {
            Files.writeString(taggingFile,
                JSON.writeValueAsString(Map.of("TagSet", tagSet)), StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object-tagging",
                "--bucket", bucketName,
                "--key", key,
                "--tagging", "file://" + taggingFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        } finally {
            Files.deleteIfExists(taggingFile);
        }
    }

    @When("an explicit empty TagSet is submitted via PutObjectTagging for object {string} in bucket {string}")
    public void emptyObjectTagSetIsSubmitted(String key, String bucketName) throws Exception {
        applyObjectTagSet(key, bucketName, List.of());
    }

    @When("the maximum S3 object-tag key and value lengths are applied to object {string} in bucket {string}")
    public void maximumObjectTagLengthsAreApplied(String key, String bucketName) throws Exception {
        applyObjectTagSet(key, bucketName, List.of(Map.of(
            "Key", "😀".repeat(128),
            "Value", "😀".repeat(256))));
    }

    @When("an object tag with an overlong {string} of {int} Unicode characters is applied to object {string} in bucket {string} using character {string}")
    public void overlongObjectTagComponentIsApplied(
            String component, int length, String key, String bucketName, String character) throws Exception {
        assertTrue(List.of("key", "value").contains(component), "Unknown object-tag component: " + component);
        String tagKey = component.equals("key") ? character.repeat(length) : "owner";
        String tagValue = component.equals("value") ? character.repeat(length) : "replacement";
        applyObjectTagSet(key, bucketName, List.of(Map.of("Key", tagKey, "Value", tagValue)));
    }

    private void applyObjectTagSet(String key, String bucketName, List<Map<String, String>> tagSet)
            throws Exception {
        bucket = bucketName;
        objectKey = key;
        Path taggingFile = Files.createTempFile("phase5awscli-object-tags-length-", ".json");
        try {
            Files.writeString(taggingFile,
                JSON.writeValueAsString(Map.of("TagSet", tagSet)), StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object-tagging",
                "--bucket", bucketName,
                "--key", key,
                "--tagging", "file://" + taggingFile.toAbsolutePath());
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        } finally {
            Files.deleteIfExists(taggingFile);
        }
    }

    @When("{string} is requested with version ID {string} for object {string} in bucket {string} with tag set:")
    public void versionSpecificObjectTaggingIsRequested(
            String operation, String versionId, String key, String bucketName, DataTable tags) throws Exception {
        bucket = bucketName;
        objectKey = key;
        AwsResult result;
        Path taggingFile = null;
        try {
            result = switch (operation) {
                case "PutObjectTagging" -> {
                    taggingFile = Files.createTempFile("phase5awscli-version-object-tags-", ".json");
                    Files.writeString(taggingFile,
                        JSON.writeValueAsString(Map.of("TagSet", tags.asMaps(String.class, String.class))),
                        StandardCharsets.UTF_8);
                    yield runAws("put-object-tagging", "--bucket", bucketName, "--key", key,
                        "--version-id", versionId, "--tagging", "file://" + taggingFile.toAbsolutePath());
                }
                case "GetObjectTagging" -> runAws("get-object-tagging", "--bucket", bucketName,
                    "--key", key, "--version-id", versionId);
                case "DeleteObjectTagging" -> runAws("delete-object-tagging", "--bucket", bucketName,
                    "--key", key, "--version-id", versionId);
                default -> throw new IllegalArgumentException("Unsupported object-tagging operation: " + operation);
            };
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        } finally {
            if (taggingFile != null) {
                Files.deleteIfExists(taggingFile);
            }
        }
    }

    @When("the S3 PutObject API stores object {string} in bucket {string} with body {string} and x-amz-tagging header {string}")
    public void putObjectWithInlineTagging(String key, String bucketName, String body, String tagging) throws Exception {
        Path file = Files.createTempFile("phase5awscli-inline-tagging-", ".bin");
        try {
            Files.writeString(file, body, StandardCharsets.UTF_8);
            AwsResult result = runAws("put-object", "--bucket", bucketName, "--key", key,
                "--body", file.toString(), "--tagging", tagging);
            lastStatusCode = result.exitCode() == 0 ? 200 : -1;
            lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        } finally {
            Files.deleteIfExists(file);
        }
    }

    @When("object tags are requested for {string} in bucket {string}")
    public void objectTagsAreRequestedForInBucket(String key, String bucketName) throws Exception {
        bucket = bucketName;
        objectKey = key;
        AwsResult result = runAws("get-object-tagging", "--bucket", bucketName, "--key", key);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        assertEquals(0, result.exitCode(),
            () -> "get-object-tagging should succeed: " + result.combined());
    }

    @When("object tags are deleted for {string} in bucket {string}")
    public void objectTagsAreDeletedForInBucket(String key, String bucketName) throws Exception {
        bucket = bucketName;
        objectKey = key;
        AwsResult result = runAws("delete-object-tagging", "--bucket", bucketName, "--key", key);
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
        lastStatusCode = result.exitCode() == 0 ? 204 : -1;
        assertEquals(0, result.exitCode(),
            () -> "delete-object-tagging should succeed: " + result.combined());
    }

    /**
     * Saves the ETag captured during the preceding {@code put-object} step under
     * the given alias name for use in conditional request headers.
     */
    @Given("any previous object for key {string} in bucket {string} is removed through DeleteObject")
    public void removePreviousObject(String key, String bucketName) throws Exception {
        AwsResult deletion = runAws("delete-object", "--bucket", bucketName, "--key", key);
        assertEquals(0, deletion.exitCode(),
            () -> "DeleteObject should remove the stale scenario object: " + deletion.combined());
        doHttpGet(bucketName, key, Map.of());
        assertEquals(404, lastStatusCode,
            "DeleteObject should leave the conditional-write destination absent");
        this.bucket = bucketName;
        this.objectKey = key;
    }

    @Given("the PutObject ETag for {string} is saved as {string}")
    public void putObjectEtagIsSavedAs(String key, String name) {
        String etag = etagsByObjectKey.get(key);
        assertNotNull(etag,
            "PutObject ETag should have been captured for key: " + key);
        savedEtags.put(name, etag);
    }

    @When("PutObject writes object {string} in bucket {string} with body {string} and header {string} set to {string}")
    public void conditionalPutObject(
            String key, String bucketName, String body, String header, String value) throws Exception {
        bucket = bucketName;
        objectKey = key;
        Path tempFile = Files.createTempFile("phase5awscli-conditional-put-", ".bin");
        try {
            Files.writeString(tempFile, body, StandardCharsets.UTF_8);
            AwsResult result = runAwsWithDebug("put-object",
                "--bucket", bucketName,
                "--key", key,
                "--body", tempFile.toString(),
                "--" + header.toLowerCase(java.util.Locale.ROOT), value);
            lastCommandExitCode = result.exitCode();
            lastStatusCode = result.exitCode() == 0 ? 200 : awsHttpStatus(result.combined());
            lastBody = (result.exitCode() == 0 ? result.stdout() : result.combined())
                .getBytes(StandardCharsets.UTF_8);
            lastPutEtag = result.exitCode() == 0
                ? extractJsonStringValue(result.stdout(), "ETag") : null;
            if (lastPutEtag != null) {
                etagsByObjectKey.put(key, lastPutEtag);
            }
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @When("PutObject writes object {string} in bucket {string} with body {string} and header {string} set to the saved ETag {string}")
    public void conditionalPutObjectWithSavedEtag(
            String key, String bucketName, String body, String header, String savedName) throws Exception {
        String etag = savedEtags.get(savedName);
        assertNotNull(etag, "saved ETag should exist: " + savedName);
        conditionalPutObject(key, bucketName, body, header, etag);
    }

    @Then("the PutObject ETag is saved as {string}")
    public void responsePutObjectEtagIsSavedAs(String name) {
        assertNotNull(lastPutEtag, "successful PutObject response should contain an ETag");
        savedEtags.put(name, lastPutEtag);
        etagsByObjectKey.put(objectKey, lastPutEtag);
    }

    @When("two PutObject requests concurrently attempt different bodies for {string} in bucket {string} with If-None-Match {string}")
    public void concurrentConditionalPutObject(String key, String bucketName, String condition) throws Exception {
        bucket = bucketName;
        objectKey = key;
        String firstBody = "concurrent-writer-a";
        String secondBody = "concurrent-writer-b";
        Path firstFile = Files.createTempFile("phase5awscli-concurrent-put-a-", ".bin");
        Path secondFile = Files.createTempFile("phase5awscli-concurrent-put-b-", ".bin");
        try {
            Files.writeString(firstFile, firstBody, StandardCharsets.UTF_8);
            Files.writeString(secondFile, secondBody, StandardCharsets.UTF_8);
            var first = CompletableFuture.supplyAsync(() -> {
                try {
                    return runAwsWithDebug("put-object", "--bucket", bucketName, "--key", key,
                        "--body", firstFile.toString(), "--if-none-match", condition);
                } catch (Exception failure) {
                    throw new CompletionException(failure);
                }
            });
            var second = CompletableFuture.supplyAsync(() -> {
                try {
                    return runAwsWithDebug("put-object", "--bucket", bucketName, "--key", key,
                        "--body", secondFile.toString(), "--if-none-match", condition);
                } catch (Exception failure) {
                    throw new CompletionException(failure);
                }
            });
            CompletableFuture.allOf(first, second).get(65, TimeUnit.SECONDS);
            AwsResult firstResult = first.join();
            AwsResult secondResult = second.join();
            boolean firstWon = firstResult.exitCode() == 0;
            boolean secondWon = secondResult.exitCode() == 0;
            assertNotEquals(firstWon, secondWon,
                "exactly one conditional request must publish; CLI exit codes were "
                    + firstResult.exitCode() + " and " + secondResult.exitCode());
            AwsResult rejected = firstWon ? secondResult : firstResult;
            concurrentConditionalWinnerStatus = 200;
            concurrentConditionalLoserStatus = awsHttpStatus(rejected.combined());
            concurrentConditionalLoserResponse = rejected.combined();
            concurrentConditionalWinnerBody = firstWon ? firstBody : secondBody;
            if (firstWon) {
                lastPutEtag = extractJsonStringValue(firstResult.stdout(), "ETag");
            } else {
                lastPutEtag = extractJsonStringValue(secondResult.stdout(), "ETag");
            }
            if (lastPutEtag != null) {
                etagsByObjectKey.put(key, lastPutEtag);
            }
        } finally {
            Files.deleteIfExists(firstFile);
            Files.deleteIfExists(secondFile);
        }
    }

    @Then("exactly one request succeeds and the other returns S3 precondition failure or conditional-request conflict")
    public void concurrentConditionalPutObjectHasOneWinner() {
        assertEquals(200, concurrentConditionalWinnerStatus);
        assertTrue(concurrentConditionalLoserStatus == 412 || concurrentConditionalLoserStatus == 409,
            "the losing request must return 412 or 409: " + concurrentConditionalLoserResponse);
        String expectedCode = concurrentConditionalLoserStatus == 412
            ? "PreconditionFailed" : "ConditionalRequestConflict";
        assertTrue(concurrentConditionalLoserResponse.contains(expectedCode),
            concurrentConditionalLoserResponse);
    }

    @Then("GetObject returns the complete bytes from the successful request for {string} in bucket {string}")
    public void getConditionalWriteWinner(String key, String bucketName) {
        doHttpGet(bucketName, key, Map.of());
        assertEquals(200, lastStatusCode, new String(lastBody, StandardCharsets.UTF_8));
        assertArrayEquals(concurrentConditionalWinnerBody.getBytes(StandardCharsets.UTF_8), lastBody,
            "the committed object must be exactly the winning request body");
    }

    @Then("the response header {string} matches the saved ETag value {string}")
    public void responseHeaderMatchesSavedEtag(String header, String savedName) {
        String expected = savedEtags.get(savedName);
        assertNotNull(expected, "saved ETag should exist: " + savedName);
        assertNotNull(lastHttpHeaders, "a raw HTTP response should have been captured");
        assertEquals(expected, lastHttpHeaders.firstValue(header).orElse(null));
    }

    // ── Multipart upload steps ────────────────────────────────────────────────

    /**
     * Initiates a multipart upload for the current bucket and object key via
     * {@code aws s3api create-multipart-upload}. Parses the {@code UploadId}.
     */
    @Given("a multipart upload is initiated for the bucket")
    public void aMultipartUploadIsInitiatedForTheBucket() throws Exception {
        assertNotNull(bucket, "bucket should be set before initiating multipart upload");
        assertNotNull(objectKey, "objectKey should be set before initiating multipart upload");
        AwsResult result = runAws("create-multipart-upload",
            "--bucket", bucket,
            "--key", objectKey);
        assertEquals(0, result.exitCode(),
            () -> "create-multipart-upload should succeed: " + result.combined());
        lastStatusCode = 200;
        uploadId = extractJsonStringValue(result.stdout(), "UploadId");
        assertFalse(uploadId.isBlank(),
            "create-multipart-upload response should contain UploadId");
    }

    /**
     * Uploads a numbered part with literal content via {@code aws s3api upload-part}.
     * Captures the part ETag for use in {@code complete-multipart-upload}.
     * Accepts both the {@code When} form (with {@code a}) and the {@code Given} form.
     */
    @Given("part number {int} is uploaded with content {string}")
    @When("a part number {int} is uploaded with content {string}")
    public void partNumberIsUploadedWithContent(int partNumber, String content) throws Exception {
        assertNotNull(uploadId, "uploadId should be available before uploading parts");
        Path tempFile = Files.createTempFile("phase5awscli-part-", ".bin");
        try {
            Files.writeString(tempFile, content, StandardCharsets.UTF_8);
            AwsResult result = runAws("upload-part",
                "--bucket", bucket,
                "--key", objectKey,
                "--upload-id", uploadId,
                "--part-number", String.valueOf(partNumber),
                "--body", tempFile.toString());
            assertEquals(0, result.exitCode(),
                () -> "upload-part " + partNumber + " should succeed: " + result.combined());
            lastStatusCode = 200;
            String etag = extractJsonStringValue(result.stdout(), "ETag");
            lastPartEtag = etag;
            partEtags.put(partNumber, etag);
        } finally {
            Files.deleteIfExists(tempFile);
        }
    }

    @Given("object {string} in bucket {string} contains {int} bytes of repeating ASCII {string}")
    public void objectContainsRepeatedAscii(String key, String bucketName, int size, String pattern) throws Exception {
        assertEquals("abcdefghij", pattern);
        assertTrue(size == 5_242_880 || size == 5_242_881);
        objectIsStoredInBucketWithBody(key, bucketName,
            pattern.repeat(size / pattern.length()) + pattern.substring(0, size % pattern.length()));
    }

    @When("part number {int} copies source object {string} from bucket {string} with range {string}")
    public void copyPartWithRange(int partNumber, String sourceKey, String sourceBucket, String range) throws Exception {
        assertNotNull(uploadId, "uploadId should be available before copying parts");
        AwsResult result = runAws("upload-part-copy", "--bucket", bucket, "--key", objectKey,
            "--upload-id", uploadId, "--part-number", String.valueOf(partNumber),
            "--copy-source", sourceBucket + "/" + sourceKey, "--copy-source-range", range);
        assertEquals(0, result.exitCode(), () -> "ranged upload-part-copy should succeed: " + result.combined());
        lastStatusCode = 200;
        String etag = extractJsonStringValue(result.stdout(), "ETag");
        lastPartEtag = etag;
        partEtags.put(partNumber, etag);
    }

    @When("part number {int} attempts to copy source object {string} from bucket {string} with range {string}")
    public void attemptCopyPartWithRange(int partNumber, String sourceKey, String sourceBucket, String range) throws Exception {
        assertNotNull(uploadId, "uploadId should be available before copying parts");
        AwsResult result = runAws("upload-part-copy", "--bucket", bucket, "--key", objectKey,
            "--upload-id", uploadId, "--part-number", String.valueOf(partNumber),
            "--copy-source", sourceBucket + "/" + sourceKey, "--copy-source-range", range);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
    }

    @Then("the part copy fails with S3 error code {string}")
    public void partCopyFailsWithCode(String code) {
        assertEquals(-1, lastStatusCode, "AWS CLI must report a failed copy");
        serviceErrorCodeIs(code);
    }

    @Then("the upload part copy response ETag equals {string}")
    public void uploadPartCopyResponseEtagEquals(String expected) {
        assertEquals(expected, lastPartEtag);
    }

    @Then("the response body has length {int} and exact UTF-8 text {string}")
    public void responseHasExactLengthAndText(int length, String expected) {
        assertEquals(length, lastBody.length, "response byte length");
        assertEquals(expected, new String(lastBody, StandardCharsets.UTF_8));
    }

    @When("object {string} is copied to {string} in bucket {string}")
    public void copyObjectInBucket(String sourceKey, String destinationKey, String bucketName) throws Exception {
        AwsResult result = runAws("copy-object", "--bucket", bucketName, "--key", destinationKey,
            "--copy-source", bucketName + "/" + sourceKey);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string}")
    public void copyObjectWithTaggingDirective(String source, String destination, String bucketName,
                                               String directive) throws Exception {
        var args = new ArrayList<String>(List.of("copy-object", "--bucket", bucketName, "--key", destination,
            "--copy-source", bucketName + "/" + source));
        if (!"DEFAULT".equals(directive)) {
            args.add("--tagging-directive");
            args.add(directive);
        }
        AwsResult result = runAws(args.toArray(String[]::new));
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
    }

    @When("CopyObject copies {string} to {string} in bucket {string} with tagging directive {string} and tagging header {string}")
    public void copyObjectWithTaggingDirective(String source, String destination, String bucketName,
                                               String directive, String tags) throws Exception {
        AwsResult result = runAws("copy-object", "--bucket", bucketName, "--key", destination,
            "--copy-source", bucketName + "/" + source, "--tagging-directive", directive, "--tagging", tags);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
    }

    @Then("the copy request fails with S3 error code {string}")
    public void copyRequestFailsWithCode(String code) {
        assertEquals(-1, lastStatusCode, "AWS CLI must report a failed copy");
        serviceErrorCodeIs(code);
    }

    @When("part number {int} is uploaded by copying object {string} from bucket {string}")
    public void partNumberIsUploadedByCopyingObjectFromBucket(int partNumber, String sourceKey, String sourceBucket) throws Exception {
        assertNotNull(uploadId, "uploadId should be available before copying parts");
        AwsResult result = runAws("upload-part-copy",
            "--bucket", bucket,
            "--key", objectKey,
            "--upload-id", uploadId,
            "--part-number", String.valueOf(partNumber),
            "--copy-source", sourceBucket + "/" + sourceKey);
        assertEquals(0, result.exitCode(),
            () -> "upload-part-copy " + partNumber + " should succeed: " + result.combined());
        lastStatusCode = 200;
        String etag = extractJsonStringValue(result.stdout(), "ETag");
        lastPartEtag = etag;
        partEtags.put(partNumber, etag);
    }

    @When("part number {int} is copied from object {string} in bucket {string} with source condition {string} value {string}")
    public void copyPartWithSourceCondition(int partNumber, String sourceKey, String sourceBucket,
                                            String condition, String value) throws Exception {
        assertNotNull(uploadId, "uploadId should be available before copying parts");
        AwsResult result = runAws("upload-part-copy", "--bucket", bucket, "--key", objectKey,
            "--upload-id", uploadId, "--part-number", String.valueOf(partNumber),
            "--copy-source", sourceBucket + "/" + sourceKey, "--copy-source-" + condition, value);
        lastStatusCode = result.exitCode() == 0 ? 200 : -1;
        lastBody = result.combined().getBytes(StandardCharsets.UTF_8);
    }

    @Then("the conditional part copy fails with PreconditionFailed")
    public void conditionalPartCopyFailsWithPreconditionFailed() {
        assertEquals(-1, lastStatusCode, "AWS CLI must report a failed conditional copy");
        serviceErrorCodeIs("PreconditionFailed");
    }

    /**
     * Completes the multipart upload in part-number order via
     * {@code aws s3api complete-multipart-upload}. Captures the multipart ETag.
     */
    @When("the multipart upload is completed with all uploaded parts in order")
    public void theMultipartUploadIsCompletedWithAllUploadedPartsInOrder() throws Exception {
        assertNotNull(uploadId, "uploadId should be available before completing");
        assertFalse(partEtags.isEmpty(), "at least one uploaded part should exist");

        // Build the parts JSON required by complete-multipart-upload
        StringBuilder partsJson = new StringBuilder("{\"Parts\":[");
        boolean first = true;
        List<Integer> sortedPartNumbers = new ArrayList<>(partEtags.keySet());
        sortedPartNumbers.sort(Integer::compareTo);
        for (int partNum : sortedPartNumbers) {
            if (!first) partsJson.append(",");
            first = false;
            // ETag stored as "abc..." (with actual quote chars); escape for JSON embedding
            String etag = partEtags.get(partNum);
            String escapedEtag = etag.replace("\"", "\\\"");
            partsJson.append("{\"PartNumber\":").append(partNum)
                .append(",\"ETag\":\"").append(escapedEtag).append("\"}");
        }
        partsJson.append("]}");

        Path jsonFile = Files.createTempFile("phase5awscli-complete-", ".json");
        try {
            Files.writeString(jsonFile, partsJson.toString(), StandardCharsets.UTF_8);
            AwsResult result = runAws("complete-multipart-upload",
                "--bucket", bucket,
                "--key", objectKey,
                "--upload-id", uploadId,
                "--multipart-upload", "file://" + jsonFile.toAbsolutePath());
            assertEquals(0, result.exitCode(),
                () -> "complete-multipart-upload should succeed: " + result.combined());
            lastStatusCode = 200;
            lastCompleteEtag = extractJsonStringValue(result.stdout(), "ETag");
        } finally {
            Files.deleteIfExists(jsonFile);
        }
    }

    // ── Range GET steps ───────────────────────────────────────────────────────

    /**
     * Issues a GET request with a {@code Range} header using Java's
     * {@link HttpClient} to capture the precise HTTP status code (206 or 416),
     * response body bytes, and {@code Content-Range} response header.
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} with Range header {string}")
    public void getObjectWithRangeHeader(String key, String bucketName, String range) {
        doHttpGet(bucketName, key, Map.of("Range", range));
    }

    /**
     * Issues a plain GET request (no Range header) using Java's {@link HttpClient}.
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} without a Range header")
    public void getObjectWithoutRangeHeader(String key, String bucketName) {
        doHttpGet(bucketName, key, Map.of());
    }

    // ── Conditional GET steps ─────────────────────────────────────────────────

    /**
     * Issues a GET with a conditional header whose value is the named saved ETag
     * (e.g., {@code If-Match}, {@code If-None-Match}) using Java's {@link HttpClient}.
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to the saved ETag {string}")
    public void getObjectWithSavedEtagHeader(String key, String bucketName, String header, String savedName) {
        String value = savedEtags.get(savedName);
        assertNotNull(value, "saved ETag should exist for name: " + savedName);
        doHttpGet(bucketName, key, Map.of(header, value));
    }

    /**
     * Issues a GET with a conditional header set to a literal value using Java's
     * {@link HttpClient}.
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to value {string}")
    public void getObjectWithLiteralHeader(String key, String bucketName, String header, String value) {
        doHttpGet(bucketName, key, Map.of(header, value));
    }

    /**
     * Issues a GET with {@code If-Modified-Since} or {@code If-Unmodified-Since} set to
     * a timestamp one day in the future (i.e., after the object's last modification time).
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to a timestamp after the object's last modification time")
    public void getObjectWithTimestampAfterLastModification(String key, String bucketName, String header) {
        String futureDate = DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now().plusDays(1));
        doHttpGet(bucketName, key, Map.of(header, futureDate));
    }

    /**
     * Issues a GET with {@code If-Modified-Since} or {@code If-Unmodified-Since} set to
     * a timestamp one day in the past (i.e., before the object's last modification time).
     */
    @When("the S3 GetObject API fetches object {string} from bucket {string} with header {string} set to a timestamp before the object's last modification time")
    public void getObjectWithTimestampBeforeLastModification(String key, String bucketName, String header) {
        String pastDate = DateTimeFormatter.RFC_1123_DATE_TIME.format(ZonedDateTime.now().minusDays(1));
        doHttpGet(bucketName, key, Map.of(header, pastDate));
    }

    // ── Assertion steps ───────────────────────────────────────────────────────

    @Then("the response status is {int}")
    public void theResponseStatusIs(int expectedStatus) {
        assertEquals(expectedStatus, lastStatusCode,
            "HTTP response status mismatch; last body: " + new String(lastBody, StandardCharsets.UTF_8));
    }

    @Then("the bucket versioning response contains an {string} versioning status")
    public void bucketVersioningResponseContainsStatus(String expectedStatus) throws IOException {
        JsonNode document = JSON.readTree(lastBody);
        assertEquals(expectedStatus, document.path("Status").asText(),
            "AWS CLI versioning response status mismatch: " + document);
    }

    @Then("no object version ID is returned")
    public void noObjectVersionIdIsReturned() throws IOException {
        JsonNode document = JSON.readTree(lastBody);
        JsonNode versionId = document.path("VersionId");
        assertTrue(versionId.isMissingNode() || versionId.isNull() || versionId.asText().isBlank(),
            "unversioned bucket must not return an object version ID: " + document);
    }

    @Then("a non-blank object version ID is returned")
    public void nonBlankObjectVersionIdIsReturned() throws IOException {
        JsonNode document = JSON.readTree(lastBody);
        JsonNode versionId = document.path("VersionId");
        assertTrue(versionId.isTextual() && !versionId.asText().isBlank(),
            "versioned bucket must return a non-blank VersionId: " + document);
    }

    @Then("the bucket versioning response does not contain an {string} versioning status")
    public void bucketVersioningResponseDoesNotContainStatus(String expectedStatus) throws IOException {
        JsonNode document = JSON.readTree(lastBody);
        JsonNode status = document.path("Status");
        assertFalse(status.isTextual() && expectedStatus.equals(status.asText()),
            () -> "AWS CLI versioning response must not report " + expectedStatus + ": " + document);
    }

    @Then("the object lock configuration response reports {string} with default retention {string} for {int} days")
    public void objectLockConfigurationResponseReportsDefaultRetention(
            String enabled, String mode, int days) throws IOException {
        JsonNode document = JSON.readTree(lastBody).path("ObjectLockConfiguration");
        assertEquals(enabled, document.path("ObjectLockEnabled").asText(), document.toString());
        assertEquals(mode, document.path("Rule").path("DefaultRetention").path("Mode").asText(),
            document.toString());
        assertEquals(days, document.path("Rule").path("DefaultRetention").path("Days").asInt(),
            document.toString());
    }

    @Then("the service error code is {string}")
    public void serviceErrorCodeIs(String expectedCode) {
        String response = new String(lastBody, StandardCharsets.UTF_8);
        assertTrue(response.contains(expectedCode),
            "AWS CLI error should contain service code " + expectedCode + ": " + response);
    }

    @Then("the tagging request fails with S3 error code {string}")
    public void taggingRequestFailsWithS3ErrorCode(String expectedCode) {
        assertEquals(-1, lastStatusCode,
            "AWS CLI should report a failed request; body: " + new String(lastBody, StandardCharsets.UTF_8));
        serviceErrorCodeIs(expectedCode);
    }

    @Then("the version-specific object-tagging request fails with NoSuchVersion")
    public void versionSpecificObjectTaggingRequestFailsWithNoSuchVersion() {
        assertEquals(-1, lastStatusCode,
            "AWS CLI should report a failed request for unknown versionId; body: "
                + new String(lastBody, StandardCharsets.UTF_8));
        serviceErrorCodeIs("NoSuchVersion");
    }

    @Then("the response body contains {string}")
    public void responseBodyContains(String expected) {
        String response = new String(lastBody, StandardCharsets.UTF_8);
        assertTrue(response.contains(expected),
            "AWS CLI response should contain '" + expected + "': " + response);
    }

    @Then("the GetObjectTagging response returns exactly these tags:")
    public void objectTaggingResponseReturnsExactlyTheseTags(DataTable expectedTagTable) throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging response should contain a TagSet array");
        List<Map<String, String>> expectedRows = expectedTagTable.asMaps(String.class, String.class);
        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> row : expectedRows) {
            expected.put(row.get("Key"), row.get("Value"));
        }
        Map<String, String> actual = new HashMap<>();
        for (JsonNode tag : tagSet) {
            actual.put(tag.path("Key").asText(), tag.path("Value").asText());
        }
        assertEquals(expected, actual, tagSet.toString());
    }

    @Then("the response body contains tag key {string} with value {string}")
    public void responseBodyContainsTagKeyWithValue(String expectedKey, String expectedValue) throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging response should contain a TagSet array");
        boolean found = false;
        for (JsonNode tag : tagSet) {
            if (expectedKey.equals(tag.path("Key").asText())
                    && expectedValue.equals(tag.path("Value").asText())) {
                found = true;
                break;
            }
        }
        assertTrue(found, "GetObjectTagging should contain " + expectedKey + "=" + expectedValue
            + ": " + new String(lastBody, StandardCharsets.UTF_8));
    }

    @Then("GetObjectTagging returns exactly one tag with a 128-character key and a 256-character value")
    public void objectTaggingReturnsMaximumUnicodeLengths() throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging response should contain a TagSet array");
        assertEquals(1, tagSet.size(), "GetObjectTagging should return exactly one tag");
        String key = tagSet.get(0).path("Key").asText();
        String value = tagSet.get(0).path("Value").asText();
        assertEquals(128, key.codePointCount(0, key.length()), key);
        assertEquals(256, value.codePointCount(0, value.length()), value);
        assertTrue(key.codePoints().allMatch(codePoint -> codePoint == 0x1F600), key);
        assertTrue(value.codePoints().allMatch(codePoint -> codePoint == 0x1F600), value);
    }

    @Then("GetBucketTagging returns the exact 50-tag boundary set")
    public void bucketTaggingReturnsExactBoundarySet() throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        assertTrue(tagSet.isArray(), "GetBucketTagging response must contain a TagSet array");
        assertEquals(50, tagSet.size(), "GetBucketTagging must return the exact 50-tag boundary set");
        Map<String, String> actual = new HashMap<>();
        for (JsonNode tag : tagSet) {
            actual.put(tag.path("Key").asText(), tag.path("Value").asText());
        }
        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> tag : maximumBucketTagSet()) {
            expected.put(tag.get("Key"), tag.get("Value"));
        }
        assertEquals(expected, actual, tagSet.toString());
    }

    @Then("GetBucketTagging returns exactly one tag {string} = {string}")
    public void bucketTaggingReturnsExactlyOneTag(String expectedKey, String expectedValue) throws Exception {
        JsonNode tagSet = JSON.readTree(new String(lastBody, StandardCharsets.UTF_8)).path("TagSet");
        assertTrue(tagSet.isArray(), "GetBucketTagging response must contain a TagSet array");
        assertEquals(1, tagSet.size(), "GetBucketTagging must return exactly one tag");
        assertEquals(expectedKey, tagSet.get(0).path("Key").asText());
        assertEquals(expectedValue, tagSet.get(0).path("Value").asText());
    }

    @Then("GetBucketTagging returns exactly these tags:")
    public void bucketTaggingReturnsExactlyTheseTags(DataTable expectedTagTable) throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        List<Map<String, String>> expectedRows = expectedTagTable.asMaps(String.class, String.class);
        assertTrue(tagSet.isArray(), "GetBucketTagging response must contain a TagSet array");
        assertEquals(expectedRows.size(), tagSet.size(),
            "GetBucketTagging must return the complete submitted tag set");

        Map<String, String> expected = new HashMap<>();
        for (Map<String, String> row : expectedRows) {
            expected.put(row.get("Key"), row.get("Value"));
        }
        Map<String, String> actual = new HashMap<>();
        for (JsonNode tag : tagSet) {
            actual.put(tag.path("Key").asText(), tag.path("Value").asText());
        }
        assertEquals(expected, actual, new String(lastBody, StandardCharsets.UTF_8));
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

    @Then("GetBucketTagging returns an empty tag set")
    public void bucketTaggingReturnsEmptyTagSet() throws Exception {
        JsonNode tagSet = JSON.readTree(new String(lastBody, StandardCharsets.UTF_8)).path("TagSet");
        assertTrue(tagSet.isArray(), "GetBucketTagging response must contain a TagSet array");
        assertEquals(0, tagSet.size(), "DeleteBucketTagging must leave no tags");
    }

    @Then("the GetObjectTagging response contains no tags")
    public void objectTaggingResponseContainsNoTags() throws Exception {
        getObjectTaggingResponseContainsAnEmptyTagSet();
    }

    @Then("the GetObjectTagging response contains an empty tag set")
    public void getObjectTaggingResponseContainsAnEmptyTagSet() throws Exception {
        JsonNode tagSet = JSON.readTree(lastBody).path("TagSet");
        assertTrue(tagSet.isArray(), "GetObjectTagging response should contain a TagSet array");
        assertEquals(0, tagSet.size(), "GetObjectTagging should return no tags after deletion");
    }

    @Then("object {string} in bucket {string} remains readable with body {string}")
    public void objectRemainsReadable(String key, String bucketName, String expectedBody) throws Exception {
        Path downloaded = Files.createTempFile("phase5-delete-bucket-retained-object-", ".bin");
        try {
            Files.deleteIfExists(downloaded);
            AwsResult result = runAws("get-object", "--bucket", bucketName,
                "--key", key, downloaded.toString());
            assertEquals(0, result.exitCode(),
                () -> "the object should remain readable after rejected DeleteBucket: " + result.combined());
            byte[] actual = Files.readAllBytes(downloaded);
            assertArrayEquals(expectedBody.getBytes(StandardCharsets.UTF_8), actual,
                "object bytes must remain unchanged after DeleteBucket is rejected");
            lastStatusCode = 200;
            lastBody = actual;
        } finally {
            Files.deleteIfExists(downloaded);
        }
    }

    @Then("the HTTP response header {string} is {string}")
    public void httpResponseHeaderIs(String name, String expected) {
        assertNotNull(lastHttpHeaders, "a raw HTTP response should have been captured");
        assertEquals(expected, lastHttpHeaders.firstValue(name).orElse(null),
            "HTTP response header mismatch: " + name + "; captured headers: " + lastHttpHeaders.map());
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
        assertNotNull(lastHttpHeaders, "a raw HTTP response should have been captured");
        List<String> actualFields = lastHttpHeaders.allValues("Vary").stream()
            .flatMap(value -> Arrays.stream(value.split(",")))
            .map(String::trim)
            .map(value -> value.toLowerCase(java.util.Locale.ROOT))
            .toList();
        List<String> expected = expectedFields.stream()
            .map(value -> value.toLowerCase(java.util.Locale.ROOT))
            .toList();
        assertTrue(actualFields.containsAll(expected),
            "Vary response fields " + actualFields + " must include " + expected
                + "; captured headers: " + lastHttpHeaders.map());
    }

    @Then("the response header {string} is absent")
    public void responseHeaderIsAbsent(String name) {
        assertNotNull(lastHttpHeaders, "a raw HTTP response should have been captured");
        assertTrue(lastHttpHeaders.firstValue(name).isEmpty(),
            "HTTP response must not contain " + name + "; captured headers: " + lastHttpHeaders.map());
    }

    @Then("the response body is {string}")
    public void theResponseBodyIs(String expected) {
        assertEquals(expected, new String(lastBody, StandardCharsets.UTF_8),
            "response body mismatch");
    }

    @Then("the Content-Range response header is {string}")
    public void contentRangeResponseHeaderIs(String expected) {
        assertEquals(expected, lastContentRange,
            "Content-Range response header mismatch");
    }

    @Then("the upload part copy response ETag is a quoted 32-character lowercase hex string")
    public void uploadPartCopyResponseEtagIsQuotedMd5Hex() {
        uploadPartResponseEtagIsQuotedMd5Hex();
    }

    @Then("the upload part response ETag is a quoted 32-character lowercase hex string")
    public void uploadPartResponseEtagIsQuotedMd5Hex() {
        assertNotNull(lastPartEtag, "upload-part ETag should have been captured");
        assertTrue(QUOTED_MD5_ETAG.matcher(lastPartEtag).matches(),
            "upload-part ETag should be quoted lowercase MD5 hex but was: " + lastPartEtag);
        assertNotEquals("\"placeholder-etag\"", lastPartEtag,
            "upload-part ETag must not be a placeholder");
    }

    @Then("the complete multipart upload ETag ends with {string} indicating the two-part composition")
    public void completeMultipartUploadEtagEndsWith(String suffix) {
        assertNotNull(lastCompleteEtag,
            "complete-multipart-upload ETag should have been captured");
        assertTrue(lastCompleteEtag.endsWith(suffix + "\""),
            "CompleteMultipartUpload ETag should end with " + suffix + "\": " + lastCompleteEtag);
        assertTrue(lastCompleteEtag.matches("\\\"[0-9a-f]{32}-2\\\""),
            "multipart ETag should match pattern \"<md5>-2\" but was: " + lastCompleteEtag);
    }

    // ── Private helpers ───────────────────────────────────────────────────────

    /**
     * Executes an HTTP GET request and captures the response status, body, and
     * {@code Content-Range} header. Uses Java's built-in {@link HttpClient} so
     * that precise status codes (206, 304, 412, 416) are available without
     * parsing AWS CLI error messages.
     */
    private void doHttpOptions(String bucketName, String key, String origin, String method, String header) {
        try {
            var request = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/" + bucketName + "/" + key))
                .header("Origin", origin)
                .header("Access-Control-Request-Method", method)
                .header("Access-Control-Request-Headers", header)
                .method("OPTIONS", HttpRequest.BodyPublishers.noBody())
                .build();
            var response = httpClient.send(request, HttpResponse.BodyHandlers.ofByteArray());
            lastStatusCode = response.statusCode();
            lastBody = response.body() != null ? response.body() : new byte[0];
            lastHttpHeaders = response.headers();
            lastContentRange = response.headers().firstValue("Content-Range").orElse(null);
        } catch (IOException e) {
            throw new UncheckedIOException("HTTP OPTIONS failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("HTTP OPTIONS was interrupted", e);
        }
    }

    private void doHttpGet(String bucketName, String key, Map<String, String> headers) {
        try {
            HttpRequest.Builder builder = HttpRequest.newBuilder()
                .uri(URI.create("http://localhost:" + port + "/" + bucketName + "/" + key))
                .GET();
            headers.forEach(builder::header);
            HttpResponse<byte[]> response = httpClient.send(
                builder.build(),
                HttpResponse.BodyHandlers.ofByteArray());
            lastStatusCode = response.statusCode();
            lastBody = response.body() != null ? response.body() : new byte[0];
            lastHttpHeaders = response.headers();
            lastContentRange = response.headers().firstValue("Content-Range").orElse(null);
        } catch (IOException e) {
            throw new UncheckedIOException("HTTP GET failed", e);
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new RuntimeException("HTTP GET was interrupted", e);
        }
    }

    /**
     * Runs an {@code aws s3api} command against the test server and returns the
     * exit code, stdout, and stderr as an {@link AwsResult}.
     */
    private AwsResult runAws(String... args) throws Exception {
        return executeAws(false, args);
    }

    private AwsResult runAwsWithDebug(String... args) throws Exception {
        return executeAws(true, args);
    }

    private AwsResult executeAws(boolean debug, String... args) throws Exception {
        List<String> command = new ArrayList<>();
        command.add("aws");
        if (debug) {
            command.add("--debug");
        }
        command.add("--endpoint-url");
        command.add("http://localhost:" + port);
        command.add("s3api");
        command.addAll(Arrays.asList(args));
        ProcessBuilder pb = new ProcessBuilder(command);
        Map<String, String> env = pb.environment();
        env.putIfAbsent("AWS_ACCESS_KEY_ID", "test");
        env.putIfAbsent("AWS_SECRET_ACCESS_KEY", "test");
        env.putIfAbsent("AWS_DEFAULT_REGION", "us-east-1");
        env.putIfAbsent("AWS_EC2_METADATA_DISABLED", "true");
        Process process = pb.start();
        CompletableFuture<String> stdoutFuture =
            CompletableFuture.supplyAsync(() -> readStream(process.getInputStream()));
        CompletableFuture<String> stderrFuture =
            CompletableFuture.supplyAsync(() -> readStream(process.getErrorStream()));
        boolean finished = process.waitFor(AWS_CLI_TIMEOUT_SECONDS, TimeUnit.SECONDS);
        if (!finished) {
            process.destroyForcibly();
            fail("AWS CLI timed out after " + AWS_CLI_TIMEOUT_SECONDS + "s: " + String.join(" ", command));
        }
        return new AwsResult(process.exitValue(), stdoutFuture.join(), stderrFuture.join());
    }

    private static int awsHttpStatus(String debugOutput) {
        var matcher = AWS_HTTP_STATUS.matcher(debugOutput);
        int status = -1;
        while (matcher.find()) {
            String capturedStatus = matcher.group(1) == null ? matcher.group(2) : matcher.group(1);
            status = Integer.parseInt(capturedStatus);
        }
        return status;
    }

    /**
     * Reads all bytes from the process stream and returns them as a UTF-8 string.
     */
    private static String readStream(InputStream stream) {
        try (stream) {
            return new String(stream.readAllBytes(), StandardCharsets.UTF_8);
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

    /**
     * Extracts a JSON string value by key from a simple JSON object.
     * Handles JSON-escaped characters inside the value (e.g., {@code \"} in ETags).
     *
     * <p>Example: {@code {"ETag": "\"abc123\""}} → {@code extractJsonStringValue(json, "ETag")} → {@code "abc123"}
     * (with actual double-quote characters).
     */
    private static String extractJsonStringValue(String json, String key) {
        // Try both "key": "value" and "key":"value" formats
        for (String marker : List.of("\"" + key + "\": \"", "\"" + key + "\":\"")) {
            int start = json.indexOf(marker);
            if (start >= 0) {
                start += marker.length();
                StringBuilder sb = new StringBuilder();
                int i = start;
                while (i < json.length()) {
                    char c = json.charAt(i);
                    if (c == '\\' && i + 1 < json.length()) {
                        sb.append(json.charAt(i + 1));
                        i += 2;
                    } else if (c == '"') {
                        break;
                    } else {
                        sb.append(c);
                        i++;
                    }
                }
                return sb.toString();
            }
        }
        return "";
    }

    /**
     * Checks whether the {@code aws} CLI binary is available on {@code PATH} and caches
     * the result as a static field so the check runs exactly once per JVM.
     */
    private static AwsCliPreflight checkAwsCliPreflight() {
        try {
            Process process = new ProcessBuilder("aws", "--version").start();
            boolean finished = process.waitFor(10, TimeUnit.SECONDS);
            if (!finished) {
                process.destroyForcibly();
                return new AwsCliPreflight(false, "AWS CLI preflight failed: `aws --version` timed out");
            }
            String out = new String(process.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
            String err = new String(process.getErrorStream().readAllBytes(), StandardCharsets.UTF_8);
            if (process.exitValue() != 0) {
                return new AwsCliPreflight(false,
                    "AWS CLI preflight failed: exit " + process.exitValue() + " " + out + err);
            }
            return new AwsCliPreflight(true, (out + err).trim());
        } catch (IOException e) {
            return new AwsCliPreflight(false,
                "AWS CLI binary not on PATH: " + e.getMessage());
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return new AwsCliPreflight(false,
                "AWS CLI preflight interrupted");
        }
    }

    // ── Value types ───────────────────────────────────────────────────────────

    private record AwsCliPreflight(boolean available, String reason) {}

    private record AwsResult(int exitCode, String stdout, String stderr) {
        String combined() {
            return (Objects.toString(stdout, "") + Objects.toString(stderr, "")).trim();
        }
    }
}
