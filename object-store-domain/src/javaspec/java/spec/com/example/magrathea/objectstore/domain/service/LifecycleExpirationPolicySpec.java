package spec.com.example.magrathea.objectstore.domain.service;

import com.example.magrathea.objectstore.domain.service.LifecycleExpirationPolicy;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration.Expiration;
import com.example.magrathea.objectstore.domain.valueobject.BucketLifecycleConfiguration.LifecycleRule;
import java.time.Instant;
import java.time.ZonedDateTime;

public class LifecycleExpirationPolicySpec extends LifecycleExpirationPolicySpecSupport {
    public void it_expires_only_matching_objects_at_the_s3_utc_day_boundary() {
        var rule = new LifecycleRule(
                "expire-staging", "Enabled", "tmp/", new Expiration("1", null), null, null);
        var lastModified = ZonedDateTime.parse("2026-10-20T12:00:00Z");
        var policy = new LifecycleExpirationPolicy();

        match(policy.isExpired(rule, "tmp/expired-report.json",
                lastModified, Instant.parse("2026-10-21T23:59:59Z")))
                .shouldReturn(false);
        match(policy.isExpired(rule, "tmp/expired-report.json",
                lastModified, Instant.parse("2026-10-22T00:00:00Z")))
                .shouldReturn(true);
        match(policy.isExpired(rule, "retained/expired-report.json",
                lastModified, Instant.parse("2026-10-22T00:00:00Z")))
                .shouldReturn(false);
    }

    public void it_expires_only_matching_objects_at_the_configured_absolute_utc_date() {
        var rule = new LifecycleRule(
                "expire-on-date", "Enabled", "tmp/",
                new Expiration(null, "2026-10-21T00:00:00Z"), null, null);
        var lastModified = ZonedDateTime.parse("2026-10-20T12:00:00Z");
        var policy = new LifecycleExpirationPolicy();

        match(policy.isExpired(rule, "tmp/date-expiring-report.json",
                lastModified, Instant.parse("2026-10-20T23:59:59Z")))
                .shouldReturn(false);
        match(policy.isExpired(rule, "tmp/date-expiring-report.json",
                lastModified, Instant.parse("2026-10-21T00:00:00Z")))
                .shouldReturn(true);
        match(policy.isExpired(rule, "retained/date-expiring-report.json",
                lastModified, Instant.parse("2026-10-21T00:00:00Z")))
                .shouldReturn(false);
    }

    public void it_interprets_date_only_expiration_as_midnight_utc_for_matching_objects() {
        var rule = new LifecycleRule(
                "expire-on-date-only", "Enabled", "tmp/",
                new Expiration(null, "2026-10-21"), null, null);
        var lastModified = ZonedDateTime.parse("2026-10-20T12:00:00Z");
        var policy = new LifecycleExpirationPolicy();

        match(policy.isExpired(rule, "tmp/date-only-expiring-report.json",
                lastModified, Instant.parse("2026-10-20T23:59:59Z")))
                .shouldReturn(false);
        match(policy.isExpired(rule, "tmp/date-only-expiring-report.json",
                lastModified, Instant.parse("2026-10-21T00:00:00Z")))
                .shouldReturn(true);
        match(policy.isExpired(rule, "retained/date-only-expiring-report.json",
                lastModified, Instant.parse("2026-10-21T00:00:00Z")))
                .shouldReturn(false);
    }
}
