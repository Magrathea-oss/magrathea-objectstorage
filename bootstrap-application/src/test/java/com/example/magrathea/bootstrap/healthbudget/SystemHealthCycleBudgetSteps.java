package com.example.magrathea.bootstrap.healthbudget;

import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import io.cucumber.datatable.DataTable;
import io.cucumber.java.After;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthCycleBudgetSteps {

    private final Map<String, ExpectedResult> expected = new LinkedHashMap<>();
    private final Map<String, SystemHealthTask.Context> offers = new LinkedHashMap<>();
    private final Map<String, AtomicLong> invocations = new LinkedHashMap<>();
    private final Map<String, String> workerThreads = new LinkedHashMap<>();
    private final List<String> invocationOrder = new ArrayList<>();
    private final List<SystemHealthTask> tasks = new ArrayList<>();
    private SystemHealthProperties properties;
    private SystemHealthMaintenanceCoordinator coordinator;
    private Map<String, Object> terminalStatus;

    @After
    public void closeCoordinator() {
        if (coordinator != null) coordinator.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "real coordinator lifecycle with ordered timer-free providers and atomic cycle-budget status");
        assertThat(requirement).isEqualTo("REQ-HEALTH-004");
    }

    @Given("one due cycle has these shared limits:")
    public void configureSharedLimits(DataTable table) {
        Map<String, String> limits = table.asMaps().get(0);
        properties = new SystemHealthProperties();
        properties.setCron("*/1 * * * * *");
        properties.setJitter(Duration.ZERO);
        properties.setMaximumRecords(integer(limits, "records"));
        properties.setMaximumInspectedBytes(number(limits, "inspected bytes"));
        properties.setMaximumRepairs(integer(limits, "repairs"));
        properties.setMaximumDeletions(integer(limits, "physical deletions"));
        properties.setMaximumCycleDuration(
                Duration.parse(limits.get("duration")));
        properties.setReadinessRequired(false);
    }

    @Given("the ordered timer-free providers would report:")
    public void orderedProviders(DataTable table) {
        for (Map<String, String> row : table.asMaps()) {
            ExpectedResult result = new ExpectedResult(
                    integer(row, "order"),
                    row.get("provider"),
                    row.get("outcome"),
                    Boolean.parseBoolean(row.get("incomplete")),
                    row.get("provider exhausted budget"),
                    number(row, "scanned"),
                    number(row, "inspected bytes"),
                    number(row, "repaired"),
                    number(row, "deleted"));
            expected.put(result.provider(), result);
            AtomicLong invocationCount = new AtomicLong();
            invocations.put(result.provider(), invocationCount);
            tasks.add(new SystemHealthTask() {
                @Override public String id() { return result.provider(); }
                @Override public int order() { return result.order(); }

                @Override
                public Mono<Result> run(Context context) {
                    return Mono.fromSupplier(() -> {
                        offers.put(id(), context);
                        invocationCount.incrementAndGet();
                        invocationOrder.add(id());
                        workerThreads.put(id(), Thread.currentThread().getName());
                        return new Result(
                                id(),
                                result.outcome(),
                                result.scanned(),
                                result.repaired(),
                                result.deleted(),
                                0,
                                0,
                                0,
                                result.inspectedBytes(),
                                result.incomplete(),
                                "NONE",
                                result.exhaustedBudget());
                    });
                }
            });
        }
        coordinator = new SystemHealthMaintenanceCoordinator(
                properties, tasks, "cycle-budget-proof");
    }

    @When("the lifecycle owner admits exactly one due cycle and is stopped after its first terminal outcome")
    public void admitOneCycle() throws InterruptedException {
        coordinator.start();
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4);
        while (cycleCount("cyclesCompleted") + cycleCount("cyclesFailed") == 0
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        coordinator.stop();
        terminalStatus = coordinator.status();
        assertThat(terminalStatus)
                .containsEntry("cyclesStarted", 1L)
                .containsEntry("cyclesCompleted", 1L)
                .containsEntry("cyclesFailed", 0L)
                .containsEntry("active", false);
    }

    @Then("provider {string} was offered {long} records, {long} inspected bytes, {long} repairs, and {long} physical deletions")
    public void providerReceivedBudget(
            String provider,
            long records,
            long inspectedBytes,
            long repairs,
            long deletions) {
        assertOffered(provider, records, inspectedBytes, repairs, deletions);
    }

    @Then("provider {string} retains incomplete task outcome {string} and provider exhausted budget {string} without ending the cycle")
    public void providerLocalStopRemainsVisible(
            String provider,
            String outcome,
            String exhaustedBudget) {
        assertThat(taskStatus(provider))
                .containsEntry("executionState", "observed")
                .containsEntry("outcome", outcome)
                .containsEntry("incomplete", true)
                .containsEntry("exhaustedBudget", exhaustedBudget);
        assertThat(invocations.get("scrub-proof")).hasValue(1);
    }

    @Then("provider {string} was offered the exact remainder of {long} records, {long} inspected bytes, {long} repairs, and {long} physical deletions")
    public void providerReceivedRemainder(
            String provider,
            long records,
            long inspectedBytes,
            long repairs,
            long deletions) {
        assertOffered(provider, records, inspectedBytes, repairs, deletions);
    }

    @Then("both providers ran serially on the one dedicated system-health worker")
    public void providersRanSerially() {
        assertThat(invocationOrder)
                .containsExactly("inventory-proof", "scrub-proof");
        assertThat(workerThreads.values())
                .hasSize(2)
                .allSatisfy(name -> assertThat(name)
                        .startsWith("system-health-worker-"));
        assertThat(workerThreads.get("inventory-proof"))
                .isEqualTo(workerThreads.get("scrub-proof"));
    }

    @Then("provider {string} was never invoked or offered a task budget and reports execution state {string}")
    public void providerDeferred(String provider, String executionState) {
        assertThat(invocations.get(provider)).hasValue(0);
        assertThat(offers).doesNotContainKey(provider);
        assertThat(taskStatus(provider))
                .containsEntry("executionState", executionState)
                .containsEntry("outcome", "DEFERRED_BY_CYCLE_BUDGET")
                .containsEntry("scanned", 0L)
                .containsEntry("inspectedBytes", 0L)
                .containsEntry("repaired", 0L)
                .containsEntry("deleted", 0L);
    }

    @Then("atomic cycle-budget status reports:")
    public void cycleBudgetStatus(DataTable table) {
        Map<String, Object> budget = cycleBudget();
        for (Map<String, String> row : table.asMaps()) {
            String dimension = row.get("budget");
            String suffix = switch (dimension) {
                case "records" -> "Records";
                case "inspected bytes" -> "InspectedBytes";
                case "repairs" -> "Repairs";
                case "physical deletions" -> "Deletions";
                default -> throw new IllegalArgumentException(
                        "unknown cycle budget dimension: " + dimension);
            };
            assertThat(((Number) budget.get("maximum" + suffix)).longValue())
                    .isEqualTo(Long.parseLong(row.get("maximum")));
            assertThat(((Number) budget.get("consumed" + suffix)).longValue())
                    .isEqualTo(Long.parseLong(row.get("consumed")));
            assertThat(((Number) budget.get("remaining" + suffix)).longValue())
                    .isEqualTo(Long.parseLong(row.get("remaining")));
        }
    }

    @Then("the successful cycle is incomplete with exhausted budgets {string}")
    public void cycleIncomplete(String commaSeparatedBudgets) {
        assertThat(cycleBudget())
                .containsEntry("state", "observed")
                .containsEntry("incomplete", true)
                .containsEntry("exhaustedBudgets",
                        List.of(commaSeparatedBudgets.split(",")));
        assertThat(terminalStatus)
                .containsEntry("cyclesCompleted", 1L)
                .containsEntry("cyclesFailed", 0L);
    }

    @Then("each provider status retains only its own reported counters while their sums equal the atomic cycle-budget totals")
    public void providerCountersRemainSeparate() {
        long scanned = 0;
        long inspectedBytes = 0;
        long repaired = 0;
        long deleted = 0;
        for (ExpectedResult result : expected.values()) {
            Map<String, Object> status = taskStatus(result.provider());
            if (invocations.get(result.provider()).get() == 0) continue;
            assertThat(status)
                    .containsEntry("scanned", result.scanned())
                    .containsEntry("inspectedBytes", result.inspectedBytes())
                    .containsEntry("repaired", result.repaired())
                    .containsEntry("deleted", result.deleted());
            scanned += result.scanned();
            inspectedBytes += result.inspectedBytes();
            repaired += result.repaired();
            deleted += result.deleted();
        }
        assertThat(cycleBudget())
                .containsEntry("consumedRecords", scanned)
                .containsEntry("consumedInspectedBytes", inspectedBytes)
                .containsEntry("consumedRepairs", repaired)
                .containsEntry("consumedDeletions", deleted);
    }

    @Then("repeated status inspection neither invokes a provider nor changes any consumed or remaining budget")
    public void statusInspectionIsReadOnly() {
        Map<String, Long> beforeInvocations = new LinkedHashMap<>();
        invocations.forEach((provider, count) ->
                beforeInvocations.put(provider, count.get()));
        Map<String, Object> beforeBudget = cycleBudget();

        Map<String, Object> first = coordinator.status();
        Map<String, Object> second = coordinator.status();

        assertThat(first).isEqualTo(second);
        assertThat(cycleBudget(first)).isEqualTo(beforeBudget);
        assertThat(cycleBudget(second)).isEqualTo(beforeBudget);
        invocations.forEach((provider, count) ->
                assertThat(count.get()).isEqualTo(beforeInvocations.get(provider)));
    }

    private void assertOffered(
            String provider,
            long records,
            long inspectedBytes,
            long repairs,
            long deletions) {
        SystemHealthTask.Context context = offers.get(provider);
        assertThat(context).isNotNull();
        assertThat(context.maximumRecords()).isEqualTo(records);
        assertThat(context.maximumInspectedBytes()).isEqualTo(inspectedBytes);
        assertThat(context.maximumRepairs()).isEqualTo(repairs);
        assertThat(context.maximumDeletions()).isEqualTo(deletions);
        assertThat(invocations.get(provider)).hasValue(1);
    }

    private long cycleCount(String name) {
        return ((Number) coordinator.status().get(name)).longValue();
    }

    @SuppressWarnings("unchecked")
    private Map<String, Object> taskStatus(String provider) {
        return (Map<String, Object>) ((Map<String, Object>) terminalStatus.get("tasks"))
                .get(provider);
    }

    private Map<String, Object> cycleBudget() {
        return cycleBudget(terminalStatus);
    }

    @SuppressWarnings("unchecked")
    private static Map<String, Object> cycleBudget(Map<String, Object> status) {
        return (Map<String, Object>) status.get("cycleBudget");
    }

    private static int integer(Map<String, String> values, String name) {
        return Integer.parseInt(values.get(name));
    }

    private static long number(Map<String, String> values, String name) {
        return Long.parseLong(values.get(name));
    }

    private record ExpectedResult(
            int order,
            String provider,
            String outcome,
            boolean incomplete,
            String exhaustedBudget,
            long scanned,
            long inspectedBytes,
            long repaired,
            long deleted) {
    }
}
