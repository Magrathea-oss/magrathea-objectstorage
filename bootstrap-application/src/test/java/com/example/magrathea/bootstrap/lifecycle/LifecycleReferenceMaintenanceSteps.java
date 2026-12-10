package com.example.magrathea.bootstrap.lifecycle;

import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.storageengine.application.port.S3LifecycleMaintenancePort;
import io.cucumber.java.After;
import io.cucumber.java.Before;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.charset.StandardCharsets;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Mechanism-level Ability glue using the real durable reference and capacity adapters. */
public final class LifecycleReferenceMaintenanceSteps {

    private static final String ROOT = "target/storage-engine-it/lifecycle-reference-maintenance";
    private static final String EXPIRED_KEY = "tmp/expired-report.json";
    private final LifecycleReferenceMaintenanceFixture fixture =
            new LifecycleReferenceMaintenanceFixture();
    private SystemHealthTask.Result pageResult;
    private S3LifecycleMaintenancePort.Candidate staleCandidate;

    @Before
    public void resetScenario() {
        fixture.close();
        pageResult = null;
        staleCandidate = null;
    }

    @After
    public void closeFixture() {
        fixture.close();
    }

    @Given("bucket {string} has three ordered committed references under persistent root {string}")
    public void seedThreeReferences(String bucket, String root) throws Exception {
        assertEquals(LifecycleReferenceMaintenanceFixture.BUCKET, bucket);
        assertEquals(ROOT, root);
        fixture.open(root);
        fixture.seed("tmp/a-expired.json", "a");
        fixture.seed("tmp/b-expired.json", "bb");
        fixture.seed("tmp/c-expired.json", "ccc");
    }

    @Given("the lifecycle rule makes those references eligible for expiration")
    public void lifecycleRuleIsEligible() {
        var configuration = fixture.bucket().bucketConfig().getLifecycleConfiguration()
                .orElseThrow();
        assertEquals(1, configuration.rules().size());
        assertEquals("Enabled", configuration.rules().getFirst().status());
    }

    @When("one maintenance page is offered a limit of {int} records and {int} deletion")
    public void runBoundedPage(int maximumRecords, int maximumDeletions) {
        pageResult = fixture.runPage(maximumRecords, maximumDeletions);
    }

    @Then("the page examines at most {int} references, deletes at most {int}, and persists its last fully accounted coordinate")
    public void assertFirstPage(int maximumRecords, int maximumDeletions) throws Exception {
        assertNotNull(pageResult);
        assertEquals("COMPLETED", pageResult.outcome());
        assertTrue(pageResult.scanned() <= maximumRecords, pageResult.toString());
        assertTrue(pageResult.deleted() <= maximumDeletions, pageResult.toString());
        assertEquals(1, pageResult.scanned(), pageResult.toString());
        assertEquals(1, pageResult.deleted(), pageResult.toString());
        assertTrue(pageResult.incomplete(), pageResult.toString());
        assertEquals("DELETION_LIMIT", pageResult.exhaustedBudget());
        Path cursor = fixture.root().resolve(
                "metadata/system-health/s3-lifecycle-expiration.cursor");
        assertTrue(Files.isRegularFile(cursor), "bounded page must persist its continuation");
        assertEquals(List.of("tmp/a-expired.json"), fixture.visited(),
                "the task's delete port must observe exactly the accounted candidate");
        assertEquals(new S3LifecycleMaintenancePort.Coordinate(
                        LifecycleReferenceMaintenanceFixture.BUCKET, "tmp/a-expired.json"),
                fixture.persistedCursor(),
                "the durable Base64 cursor names the last fully accounted candidate");
        assertFalse(fixture.referencePresent("tmp/a-expired.json"));
        assertTrue(fixture.referencePresent("tmp/b-expired.json"));
        assertTrue(fixture.referencePresent("tmp/c-expired.json"));
        assertEquals(5, fixture.usedBytes());
    }

    @When("the maintenance task and reference index are reconstructed from the same root")
    public void reconstructTaskAndReferenceIndex() throws Exception {
        fixture.reconstruct();
        assertTrue(fixture.task().providerSnapshot().cursorPresent(),
                "new task instance must discover the durable continuation");
        assertEquals(2, fixture.referencePage(64).candidates().size(),
                "the deleted generation stays absent while the two remaining references survive");
        assertEquals(5, fixture.usedBytes(),
                "capacity usage is rebuilt from the two surviving committed references");
    }

    @When("later bounded maintenance pages resume from the durable coordinate")
    public void resumePages() {
        int pages = 0;
        while (!fixture.referencePage(64).candidates().isEmpty()) {
            if (++pages > 8) {
                throw new AssertionError("lifecycle maintenance failed to make bounded progress");
            }
            pageResult = fixture.runPage(2, 1);
            assertEquals("COMPLETED", pageResult.outcome(), pageResult.toString());
            assertTrue(pageResult.scanned() <= 2, pageResult.toString());
            assertTrue(pageResult.deleted() <= 1, pageResult.toString());
        }
    }

    @Then("all three original coordinates are visited without an unbounded page or a lost reference")
    public void assertAllCoordinatesVisited() {
        assertEquals(List.of("tmp/a-expired.json", "tmp/b-expired.json", "tmp/c-expired.json"),
                fixture.visited(), "each key must be observed at the task's delete port exactly once");
        assertTrue(fixture.referencePage(64).candidates().isEmpty());
        assertFalse(Files.exists(fixture.root().resolve(
                "metadata/system-health/s3-lifecycle-expiration.cursor")),
                "the terminal page removes its continuation");
        assertEquals(0, fixture.usedBytes());
    }

    @Given("the lifecycle reference fixture uses persistent root {string}")
    public void usePersistentRoot(String root) throws Exception {
        assertEquals(ROOT, root);
        fixture.open(root);
    }

    @Given("object {string} has an expired committed generation of {int} bytes in bucket {string}")
    public void seedOriginal(String key, int bytes, String bucket) {
        assertEquals(LifecycleReferenceMaintenanceFixture.BUCKET, bucket);
        assertEquals(EXPIRED_KEY, key);
        fixture.seed(key, "expired-report-v1");
        assertEquals(bytes, fixture.content(key).length);
    }

    @Given("bucket capacity reports exactly {int} used bytes")
    public void assertInitialCapacity(int bytes) {
        assertEquals(bytes, fixture.usedBytes());
    }

    @When("a {int}-byte replacement commits before the old lifecycle candidate is deleted")
    public void commitReplacement(int bytes) {
        staleCandidate = fixture.candidate(EXPIRED_KEY);
        fixture.seed(EXPIRED_KEY, "replacement-report-v1!!");
        assertEquals(bytes, fixture.content(EXPIRED_KEY).length);
    }

    @Then("the old candidate is rejected as stale, the replacement remains byte-exact, and used capacity remains {int} bytes")
    public void rejectStaleGeneration(int expectedUsedBytes) {
        assertNotNull(staleCandidate);
        assertEquals(S3LifecycleMaintenancePort.DeleteOutcome.STALE_GENERATION,
                fixture.repository().deleteIfCurrent(staleCandidate).block());
        assertArrayEquals("replacement-report-v1!!".getBytes(StandardCharsets.UTF_8),
                fixture.content(EXPIRED_KEY));
        assertEquals(expectedUsedBytes, fixture.usedBytes());
    }

    @When("the current {int}-byte generation receives an active legal hold")
    public void applyLegalHold(int expectedBytes) {
        assertEquals(expectedBytes, fixture.usedBytes());
        fixture.applyActiveLegalHold(EXPIRED_KEY);
    }

    @Then("lifecycle deletion returns RETAINED, its reference and hold remain, and used capacity stays {int} bytes")
    public void assertLegalHoldRetention(int expectedUsedBytes) {
        assertEquals(S3LifecycleMaintenancePort.DeleteOutcome.RETAINED,
                fixture.repository().deleteIfCurrent(fixture.candidate(EXPIRED_KEY)).block());
        assertTrue(fixture.referencePresent(EXPIRED_KEY));
        assertTrue(fixture.legalHold(EXPIRED_KEY).orElseThrow().status());
        assertEquals(expectedUsedBytes, fixture.usedBytes());
    }

    @When("the legal hold is removed and an unexpired retention period is applied")
    public void replaceHoldWithRetention() {
        fixture.applyInactiveLegalHold(EXPIRED_KEY);
        fixture.applyRetention(EXPIRED_KEY);
    }

    @Then("lifecycle deletion returns RETAINED, its reference and retention remain, and used capacity stays {int} bytes")
    public void assertObjectRetention(int expectedUsedBytes) {
        assertEquals(S3LifecycleMaintenancePort.DeleteOutcome.RETAINED,
                fixture.repository().deleteIfCurrent(fixture.candidate(EXPIRED_KEY)).block());
        assertTrue(fixture.referencePresent(EXPIRED_KEY));
        assertTrue(fixture.retentionPresent(EXPIRED_KEY));
        assertFalse(fixture.legalHold(EXPIRED_KEY).orElseThrow().status());
        assertEquals(expectedUsedBytes, fixture.usedBytes());
    }

    @When("retention is removed and the current unprotected generation is deleted exactly once")
    public void removeRetentionAndDelete() {
        fixture.removeRetention(EXPIRED_KEY);
        S3LifecycleMaintenancePort.Candidate current = fixture.candidate(EXPIRED_KEY);
        assertEquals(S3LifecycleMaintenancePort.DeleteOutcome.DELETED,
                fixture.repository().deleteIfCurrent(current).block());
        assertEquals(S3LifecycleMaintenancePort.DeleteOutcome.STALE_GENERATION,
                fixture.repository().deleteIfCurrent(current).block(),
                "replaying the old candidate cannot delete or charge the missing reference again");
    }

    @Then("its reference is absent and used capacity decreases by exactly {int} bytes")
    public void assertDeletedAndCapacityReleased(int removedBytes) {
        assertFalse(fixture.referencePresent(EXPIRED_KEY));
        assertEquals(0, fixture.usedBytes());
        assertEquals(removedBytes, "replacement-report-v1!!".getBytes(StandardCharsets.UTF_8).length);
        assertFalse(fixture.retentionPresent(EXPIRED_KEY));
        assertTrue(fixture.legalHold(EXPIRED_KEY).isEmpty());
    }
}
