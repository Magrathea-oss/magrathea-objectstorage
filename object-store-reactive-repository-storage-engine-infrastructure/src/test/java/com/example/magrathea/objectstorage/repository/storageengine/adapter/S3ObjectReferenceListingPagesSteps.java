package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.S3Object;
import com.example.magrathea.objectstore.domain.valueobject.ObjectChecksum;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import com.example.magrathea.storageengine.domain.valueobject.VersionId;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.UUID;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

public final class S3ObjectReferenceListingPagesSteps {
    private Path storageRoot;
    private S3ObjectManifestReferenceStore referenceStore;
    private String selectedBucket;
    private String selectedPrefix;
    private String reservedPrefix;
    private String exclusiveCursor;
    private int candidateLimit;
    private S3ObjectManifestReferenceStore.BucketListingPage listingPage;
    private List<S3ObjectManifestReferenceStore.Reference> candidates = List.of();
    private List<String> emittedFirstPage = List.of();

    @Before
    public void resetScenario() {
        storageRoot = null;
        referenceStore = null;
        selectedBucket = null;
        selectedPrefix = null;
        reservedPrefix = null;
        exclusiveCursor = null;
        candidateLimit = 0;
        listingPage = null;
        candidates = List.of();
        emittedFirstPage = List.of();
    }

    @After
    public void closeScenario() {
        if (referenceStore != null) {
            referenceStore.close();
        }
        if (storageRoot != null) {
            deleteTree(storageRoot);
        }
    }

    @Given("validation mode {string} is selected for the object-reference listing page")
    public void selectValidationMode(String validationMode) {
        assertEquals(
                "storage-engine reference-index Cucumber contract and filesystem inspection",
                validationMode);
    }

    @Given("storage root {string} contains current references for bucket {string}:")
    public void createBucketReferences(
            String root,
            String bucket,
            DataTable rows) throws IOException {
        storageRoot = Path.of(root).toAbsolutePath().normalize();
        if (Files.isSymbolicLink(storageRoot)) {
            throw new IllegalStateException("refusing symlink storage root " + storageRoot);
        }
        deleteTree(storageRoot);
        Path referencesRoot = storageRoot.resolve("metadata/s3-object-references");
        Files.createDirectories(referencesRoot);
        referenceStore = new S3ObjectManifestReferenceStore(referencesRoot);
        for (Map<String, String> row : rows.asMaps()) {
            saveReference(bucket, row);
        }
    }

    @Given("bucket {string} has current reference {string}")
    public void createOtherBucketReference(String bucket, String key) {
        saveReference(bucket, Map.of(
                "key", key,
                "size", "1",
                "etag", "other-bucket"));
    }

    @When("the current-reference index is queried for bucket {string} with prefix {string}, exclusive cursor {string}, reserved prefix {string}, and candidate limit {int}")
    public void queryCurrentReferencePage(
            String bucket,
            String prefix,
            String cursor,
            String excludedPrefix,
            int limit) {
        selectedBucket = bucket;
        selectedPrefix = prefix;
        reservedPrefix = excludedPrefix;
        exclusiveCursor = cursor;
        candidateLimit = limit;
        listingPage = referenceStore.findByBucketPage(
                bucket, prefix, cursor, limit, List.of(excludedPrefix));
        candidates = listingPage.candidates();
    }

    @Then("the candidate keys are in unsigned UTF-8 order:")
    public void candidateKeysAreInUtf8Order(DataTable expectedTable) {
        List<String> actual = candidates.stream()
                .map(S3ObjectManifestReferenceStore.Reference::key)
                .toList();
        List<String> expected = expectedTable.asList();
        assertEquals(expected, actual);
        assertEquals(actual.stream().sorted(S3ObjectReferenceListingPagesSteps::compareUtf8)
                .toList(), actual);
    }

    @Then("the page contains no more than {int} candidates, including the lookahead reference")
    public void pageIsBounded(int bound) {
        assertTrue(candidates.size() <= bound);
        assertEquals(candidateLimit, bound);
    }

    @Then("the index examines no more than {int} entries to produce the candidate page")
    public void indexTraversalIsBounded(int maximumExamined) {
        assertTrue(listingPage.indexEntriesExamined() <= maximumExamined,
                "examined " + listingPage.indexEntriesExamined() + " index entries");
    }

    @Then("the first {int} candidates are the emitted page and the third candidate is only its lookahead")
    public void separateEmittedPageFromLookahead(int pageSize) {
        assertEquals(pageSize + 1, candidates.size());
        emittedFirstPage = candidates.subList(0, pageSize).stream()
                .map(S3ObjectManifestReferenceStore.Reference::key)
                .toList();
        assertEquals("reports/2026/04.csv", candidates.get(pageSize).key());
    }

    @Then("no candidate is from another bucket, outside the requested prefix, at or before the cursor, or inside the reserved prefix")
    public void candidatesStayWithinQueryBounds() {
        assertTrue(candidates.stream().allMatch(reference ->
                reference.bucket().equals(selectedBucket)
                        && reference.key().startsWith(selectedPrefix)
                        && compareUtf8(reference.key(), exclusiveCursor) > 0
                        && !reference.key().startsWith(reservedPrefix)));
    }

    @When("the index is queried again with exclusive cursor {string} and candidate limit {int}")
    public void queryNextReferencePage(String cursor, int limit) {
        exclusiveCursor = cursor;
        candidateLimit = limit;
        listingPage = referenceStore.findByBucketPage(
                selectedBucket, selectedPrefix, cursor, limit, List.of(reservedPrefix));
        candidates = listingPage.candidates();
    }

    @Then("the resumed page contains no duplicate key from its preceding page")
    public void resumedPageHasNoDuplicateEmittedKey() {
        List<String> resumedKeys = candidates.stream()
                .map(S3ObjectManifestReferenceStore.Reference::key)
                .toList();
        assertTrue(resumedKeys.stream().noneMatch(emittedFirstPage::contains));
    }

    private void saveReference(String bucket, Map<String, String> row) {
        String key = row.get("key");
        long size = Long.parseLong(row.get("size"));
        String etag = row.get("etag");
        S3Object object = S3Object.create(
                        ObjectKey.of(bucket, key),
                        "STANDARD",
                        Map.of(),
                        null,
                        ObjectChecksum.of(Set.of()),
                        size)
                .withEtag(etag);
        referenceStore.save(
                        object,
                        ManifestId.generate(),
                        VersionId.of(UUID.randomUUID().toString()))
                .block();
    }

    private static int compareUtf8(String left, String right) {
        byte[] leftBytes = left.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = right.getBytes(StandardCharsets.UTF_8);
        int common = Math.min(leftBytes.length, rightBytes.length);
        for (int index = 0; index < common; index++) {
            int difference = Byte.toUnsignedInt(leftBytes[index])
                    - Byte.toUnsignedInt(rightBytes[index]);
            if (difference != 0) {
                return difference;
            }
        }
        return Integer.compare(leftBytes.length, rightBytes.length);
    }

    private static void deleteTree(Path root) {
        if (!Files.exists(root)) {
            return;
        }
        if (Files.isSymbolicLink(root)) {
            throw new IllegalStateException("refusing symlink storage root " + root);
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths.sorted(Comparator.reverseOrder()).forEach(path -> {
                try {
                    Files.deleteIfExists(path);
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            });
        } catch (IOException failure) {
            throw new UncheckedIOException(failure);
        }
    }
}
