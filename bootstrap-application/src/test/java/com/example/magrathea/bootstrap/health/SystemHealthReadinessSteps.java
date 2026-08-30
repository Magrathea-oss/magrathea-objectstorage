package com.example.magrathea.bootstrap.health;

import com.example.magrathea.bootstrap.SystemHealthMaintenanceCoordinator;
import com.example.magrathea.bootstrap.SystemHealthProperties;
import com.example.magrathea.bootstrap.SystemHealthTask;
import com.example.magrathea.bootstrap.SystemHealthTimelinessPolicy;
import io.cucumber.java.After;
import io.cucumber.java.en.But;
import io.cucumber.java.en.Given;
import io.cucumber.java.en.Then;
import io.cucumber.java.en.When;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;

import static org.assertj.core.api.Assertions.assertThat;

public class SystemHealthReadinessSteps {

    private static final Instant FIRST_DUE =
            Instant.parse("2026-09-01T02:00:00Z");

    private Duration tolerance;
    private Instant latestDue;
    private Instant lastSuccessfulDue;
    private SystemHealthTimelinessPolicy.Assessment assessment;
    private SystemHealthMaintenanceCoordinator disabledCoordinator;
    private SystemHealthMaintenanceCoordinator stoppedCoordinator;
    private final AtomicLong lifecycleTaskInvocations = new AtomicLong();

    @After
    public void closeCoordinators() {
        if (disabledCoordinator != null) disabledCoordinator.close();
        if (stoppedCoordinator != null) stoppedCoordinator.close();
    }

    @Given("validation mode {string} is selected for requirement {string}")
    public void validationModeSelected(String mode, String requirement) {
        assertThat(mode).isEqualTo(
                "deterministic UTC policy clock plus real coordinator lifecycle and atomic status inspection");
        assertThat(requirement).isEqualTo("REQ-HEALTH-008");
    }

    @Given("system-health readiness is required with overdue tolerance {string}")
    public void readinessRequired(String configuredTolerance) {
        tolerance = Duration.parse(configuredTolerance);
        assertThat(tolerance).isEqualTo(Duration.ofSeconds(30));
    }

    @Given("no system-health due instant has occurred since process start")
    public void noDueInstantOccurred() {
        assessment = SystemHealthTimelinessPolicy.assess(
                FIRST_DUE.minusSeconds(1), FIRST_DUE,
                null, null, tolerance);
        assertThat(assessment.overdue()).isFalse();
    }

    @When("the first due instant is admitted and its bounded task cycle succeeds")
    public void firstDueSucceeds() {
        latestDue = FIRST_DUE;
        lastSuccessfulDue = FIRST_DUE;
        assessment = SystemHealthTimelinessPolicy.assess(
                FIRST_DUE.plusSeconds(1), FIRST_DUE.plusSeconds(300),
                latestDue, lastSuccessfulDue, tolerance);
    }

    @Then("calendar readiness remains ready and records that due instant as successfully completed")
    public void firstDueIsFresh() {
        assertThat(assessment.overdue()).isFalse();
        assertThat(lastSuccessfulDue).isEqualTo(latestDue);
    }

    @When("a later due instant is skipped for foreground pressure or completes with a task failure")
    public void laterDueDoesNotSucceed() {
        latestDue = FIRST_DUE.plusSeconds(300);
        assessment = SystemHealthTimelinessPolicy.assess(
                latestDue, latestDue.plusSeconds(300),
                latestDue, lastSuccessfulDue, tolerance);
    }

    @Then("calendar readiness remains ready through that due instant plus {int} seconds")
    public void remainsFreshThroughTolerance(int seconds) {
        assertThat(seconds).isEqualTo(30);
        assessment = SystemHealthTimelinessPolicy.assess(
                latestDue.plusSeconds(seconds), latestDue.plusSeconds(300),
                latestDue, lastSuccessfulDue, tolerance);
        assertThat(assessment.overdue()).isFalse();
    }

    @But("the first later clock observation makes readiness not-ready with a stable overdue reason and overdue-since instant")
    public void firstLaterObservationIsOverdue() {
        assessment = SystemHealthTimelinessPolicy.assess(
                latestDue.plus(tolerance).plusNanos(1),
                latestDue.plusSeconds(300), latestDue,
                lastSuccessfulDue, tolerance);
        assertThat(assessment.overdue()).isTrue();
        assertThat(assessment.reason()).isEqualTo("DUE_CYCLE_NOT_SUCCESSFUL");
        assertThat(assessment.overdueSince()).isEqualTo(latestDue.plus(tolerance));
    }

    @When("a subsequent independently scheduled bounded cycle succeeds")
    public void independentlyScheduledCycleSucceeds() {
        latestDue = latestDue.plusSeconds(300);
        lastSuccessfulDue = latestDue;
        assessment = SystemHealthTimelinessPolicy.assess(
                latestDue.plusSeconds(1), latestDue.plusSeconds(300),
                latestDue, lastSuccessfulDue, tolerance);
    }

    @Then("the overdue condition clears without any S3 or Admin request activating maintenance")
    public void overdueClearsWithoutRequestActivation() {
        assertThat(assessment.overdue()).isFalse();
        disabledCoordinator = coordinator(false);
        disabledCoordinator.start();
        disabledCoordinator.status();
        disabledCoordinator.readiness();
        assertThat(lifecycleTaskInvocations).hasValue(0);
    }

    @Then("disabling or stopping a required calendar reports not-ready through a distinct availability reason")
    public void disabledAndStoppedHaveDistinctReasons() {
        assertThat(disabledCoordinator.readiness().ready()).isFalse();
        assertThat(disabledCoordinator.readiness().reason())
                .isEqualTo("CALENDAR_DISABLED");

        stoppedCoordinator = coordinator(true);
        stoppedCoordinator.start();
        assertThat(stoppedCoordinator.isRunning()).isTrue();
        stoppedCoordinator.stop();
        assertThat(stoppedCoordinator.readiness().ready()).isFalse();
        assertThat(stoppedCoordinator.readiness().reason())
                .isEqualTo("CALENDAR_NOT_RUNNING");
        assertThat(lifecycleTaskInvocations).hasValue(0);
    }

    @Then("status contains no bucket, object, credential, signature, key-material, or filesystem-root identity")
    public void statusIsSanitized() {
        String statuses = disabledCoordinator.status().toString()
                + stoppedCoordinator.status();
        assertThat(statuses).doesNotContain(
                "bucket", "object", "credential", "signature",
                "keyMaterial", "filesystem", "/data/", "/tmp/");
    }

    private SystemHealthMaintenanceCoordinator coordinator(boolean enabled) {
        SystemHealthProperties properties = new SystemHealthProperties();
        properties.setEnabled(enabled);
        properties.setReadinessRequired(true);
        properties.setCron("0 0 0 1 1 *");
        properties.setJitter(Duration.ZERO);
        properties.setOverdueTolerance(tolerance);
        SystemHealthTask task = new SystemHealthTask() {
            @Override public String id() { return "lifecycle-proof"; }

            @Override
            public Mono<Result> run(Context context) {
                lifecycleTaskInvocations.incrementAndGet();
                return Mono.just(new Result(id(), "COMPLETED", 1, 0, 0,
                        0, 0, 0, false, "NONE"));
            }
        };
        return new SystemHealthMaintenanceCoordinator(
                properties, List.of(task), "readiness-proof");
    }
}
