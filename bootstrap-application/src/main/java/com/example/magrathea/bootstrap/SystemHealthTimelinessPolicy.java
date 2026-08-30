package com.example.magrathea.bootstrap;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

/** Pure UTC policy for deciding whether calendar-owned health work is overdue. */
public final class SystemHealthTimelinessPolicy {

    private SystemHealthTimelinessPolicy() {}

    public static Assessment assess(
            Instant now,
            Instant nextDue,
            Instant lastDue,
            Instant lastSuccessfulDue,
            Duration tolerance) {
        Objects.requireNonNull(now, "now");
        Objects.requireNonNull(tolerance, "tolerance");
        if (tolerance.isNegative()) {
            throw new IllegalArgumentException("overdue tolerance must not be negative");
        }
        if (lastDue != null
                && (lastSuccessfulDue == null
                || lastSuccessfulDue.isBefore(lastDue))) {
            Instant overdueSince = lastDue.plus(tolerance);
            if (now.isAfter(overdueSince)) {
                return new Assessment(true, overdueSince,
                        "DUE_CYCLE_NOT_SUCCESSFUL");
            }
        }
        if (nextDue != null) {
            Instant overdueSince = nextDue.plus(tolerance);
            if (now.isAfter(overdueSince)) {
                return new Assessment(true, overdueSince,
                        "DUE_INSTANT_NOT_OBSERVED");
            }
        }
        return new Assessment(false, null, "NONE");
    }

    public record Assessment(
            boolean overdue, Instant overdueSince, String reason) {}
}
