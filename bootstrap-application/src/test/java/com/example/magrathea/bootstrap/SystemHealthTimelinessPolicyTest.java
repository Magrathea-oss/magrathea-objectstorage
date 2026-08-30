package com.example.magrathea.bootstrap;

import org.junit.jupiter.api.Test;

import java.time.Duration;
import java.time.Instant;

import static org.assertj.core.api.Assertions.assertThat;

class SystemHealthTimelinessPolicyTest {

    @Test
    void dueCycleBecomesOverdueOnlyAfterTheInclusiveToleranceBoundary() {
        Instant due = Instant.parse("2026-09-01T02:00:00Z");
        Duration tolerance = Duration.ofSeconds(30);

        var atBoundary = SystemHealthTimelinessPolicy.assess(
                due.plus(tolerance), due.plusSeconds(300), due, null, tolerance);
        var afterBoundary = SystemHealthTimelinessPolicy.assess(
                due.plus(tolerance).plusNanos(1),
                due.plusSeconds(300), due, null, tolerance);

        assertThat(atBoundary.overdue()).isFalse();
        assertThat(afterBoundary.overdue()).isTrue();
        assertThat(afterBoundary.overdueSince()).isEqualTo(due.plus(tolerance));
        assertThat(afterBoundary.reason()).isEqualTo("DUE_CYCLE_NOT_SUCCESSFUL");
    }

    @Test
    void successfulLaterDueClearsEarlierOverdueState() {
        Instant earlierDue = Instant.parse("2026-09-01T02:00:00Z");
        Instant recoveredDue = earlierDue.plusSeconds(300);

        var recovered = SystemHealthTimelinessPolicy.assess(
                recoveredDue.plusSeconds(1), recoveredDue.plusSeconds(300),
                recoveredDue, recoveredDue, Duration.ZERO);

        assertThat(recovered.overdue()).isFalse();
        assertThat(recovered.reason()).isEqualTo("NONE");
        assertThat(recovered.overdueSince()).isNull();
    }

    @Test
    void unobservedNextDueHasDistinctReason() {
        Instant nextDue = Instant.parse("2026-09-01T02:00:00Z");

        var stalled = SystemHealthTimelinessPolicy.assess(
                nextDue.plusNanos(1), nextDue, null, null, Duration.ZERO);

        assertThat(stalled.overdue()).isTrue();
        assertThat(stalled.reason()).isEqualTo("DUE_INSTANT_NOT_OBSERVED");
    }
}
