package com.example.magrathea.bootstrap.healthcatalog;

import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthTaskCatalogSteps {

    private final AtomicLong invocations = new AtomicLong();
    private final AtomicReference<SystemHealthTask.ProviderSnapshot> provider =
            new AtomicReference<>();
    private SystemHealthMaintenanceCoordinator coordinator;
    private Map<String, Object> firstStatus;
    private Map<String, Object> secondStatus;
    private Map<String, Object> observedStatus;

    @After
    public void closeCoordinator() {
        if (coordinator != null) coordinator.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real coordinator lifecycle with controlled timer-free task and atomic status inspection");
        assertThat(requirement).isEqualTo("REQ-HEALTH-009");
    }

    @Given("the registered task {string} reports provider availability {string}, cursor support {word}, cursor presence {word}, and backlog estimate {string}")
    public void registeredTaskSnapshot(
            String id,
            String availability,
            String cursorSupport,
            String cursorPresence,
            String backlogEstimate) {
        assertThat(id).isEqualTo("catalog-proof-task");
        assertThat(backlogEstimate).isEqualTo("not-estimated");
        provider.set(new SystemHealthTask.ProviderSnapshot(
                availability,
                Boolean.parseBoolean(cursorSupport),
                Boolean.parseBoolean(cursorPresence),
                -1));

        SystemHealthProperties properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumCycleDuration(Duration.ofSeconds(5));
        SystemHealthTask task = new SystemHealthTask() {
            @Override public String id() { return id; }
            @Override public ProviderSnapshot providerSnapshot() { return provider.get(); }

            @Override
            public Mono<Result> run(Context context) {
                invocations.incrementAndGet();
                return Mono.just(new Result(
                        id(), "INCOMPLETE", 64, 2, 3, 4, 5, 0,
                        true, "NONE", "RECORD_LIMIT"));
            }
        };
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "task-catalog-proof");
    }

    @When("task status is inspected twice before the coordinator starts or any due instant occurs")
    public void inspectBeforeFirstRun() {
        firstStatus = coordinator.status();
        secondStatus = coordinator.status();
    }

    @Then("that task reports execution state {string}, zero scanned, repaired, deleted, skipped, blocked, and failed counts, failure category {string}, and exhausted budget {string}")
    public void pendingTaskStatus(
            String executionState,
            String failureCategory,
            String exhaustedBudget) {
        for (Map<String, Object> status : List.of(firstStatus, secondStatus)) {
            Map<String, Object> task = task(status);
            assertThat(task)
                    .containsEntry("providerAvailability", "available")
                    .containsEntry("cursorSupported", true)
                    .containsEntry("cursorPresent", true)
                    .containsEntry("backlogEstimate", "not-estimated")
                    .containsEntry("executionState", executionState)
                    .containsEntry("outcome", "PENDING_FIRST_RUN")
                    .containsEntry("scanned", 0L)
                    .containsEntry("repaired", 0L)
                    .containsEntry("deleted", 0L)
                    .containsEntry("skipped", 0L)
                    .containsEntry("blocked", 0L)
                    .containsEntry("failed", 0L)
                    .containsEntry("lastFailureCategory", failureCategory)
                    .containsEntry("exhaustedBudget", exhaustedBudget);
        }
    }

    @Then("neither status inspection invokes the task or changes calendar counters")
    public void pendingInspectionIsReadOnly() {
        assertThat(invocations).hasValue(0);
        assertThat(firstStatus)
                .containsEntry("cyclesStarted", 0L)
                .containsEntry("cyclesCompleted", 0L)
                .containsEntry("cyclesFailed", 0L);
        assertThat(secondStatus).isEqualTo(firstStatus);
    }

    @When("the real coordinator starts and its next calendar instant admits one incomplete bounded page")
    public void admitOnePage() throws InterruptedException {
        coordinator.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(3);
        while (invocations.get() == 0 && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        while (((Number) coordinator.status().get("cyclesCompleted")).longValue() == 0
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertThat(invocations).hasValue(1);
        assertThat(((Number) coordinator.status().get("cyclesCompleted")).longValue())
                .isEqualTo(1);
        coordinator.stop();
        observedStatus = coordinator.status();
    }

    @Then("that task reports execution state {string}, outcome {string}, {int} scanned, {int} repaired, {int} deleted, {int} skipped, {int} blocked, {int} failed, failure category {string}, and exhausted budget {string}")
    public void observedTaskStatus(
            String executionState,
            String outcome,
            int scanned,
            int repaired,
            int deleted,
            int skipped,
            int blocked,
            int failed,
            String failureCategory,
            String exhaustedBudget) {
        assertThat(task(observedStatus))
                .containsEntry("providerAvailability", "available")
                .containsEntry("executionState", executionState)
                .containsEntry("outcome", outcome)
                .containsEntry("scanned", (long) scanned)
                .containsEntry("repaired", (long) repaired)
                .containsEntry("deleted", (long) deleted)
                .containsEntry("skipped", (long) skipped)
                .containsEntry("blocked", (long) blocked)
                .containsEntry("failed", (long) failed)
                .containsEntry("incomplete", true)
                .containsEntry("lastFailureCategory", failureCategory)
                .containsEntry("exhaustedBudget", exhaustedBudget);
    }

    @Then("repeated status inspection still cannot invoke the task, mutate its provider snapshot, or schedule another cycle")
    public void observedInspectionIsReadOnly() {
        SystemHealthTask.ProviderSnapshot before = provider.get();
        long beforeInvocations = invocations.get();
        Map<String, Object> repeated = coordinator.status();
        assertThat(coordinator.status()).isEqualTo(repeated);
        assertThat(invocations.get()).isEqualTo(beforeInvocations);
        assertThat(provider.get()).isSameAs(before);
        assertThat(repeated).containsEntry("cyclesStarted", 1L);
    }

    @Then("provider status contains no bucket, object, credential, signature, key-material, or filesystem-root identity")
    public void providerStatusIsSanitized() {
        assertThat(observedStatus.toString()).doesNotContain(
                "bucket", "object", "credential", "signature",
                "keyMaterial", "filesystem", "/data/", "/tmp/");
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> task(Map<String, Object> status) {
        return (Map<String, Object>) ((Map<String, Object>) status.get("tasks"))
                .get("catalog-proof-task");
    }
}
