package spec.com.example.magrathea.objectstore.domain.valueobject;

import com.example.magrathea.objectstore.domain.valueobject.ConditionalWritePrecondition;
import java.util.Optional;

public class ConditionalWritePreconditionSpec extends ConditionalWritePreconditionSpecSupport {
    public void it_allows_unconditional_writes_for_existing_and_absent_objects() {
        shouldBeARecord();
        var condition = new ConditionalWritePrecondition(null, null);
        match(condition.allows(Optional.empty())).shouldReturn(true);
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(true);
    }

    public void it_allows_if_match_only_when_a_current_etag_matches() {
        var condition = new ConditionalWritePrecondition("\"current-etag\"", null);
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(true);
        match(condition.allows(Optional.of("\"different-etag\""))).shouldReturn(false);
        match(condition.allows(Optional.empty())).shouldReturn(false);
    }

    public void it_treats_if_match_wildcard_as_a_requirement_that_an_object_exists() {
        var condition = new ConditionalWritePrecondition("*", null);
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(true);
        match(condition.allows(Optional.empty())).shouldReturn(false);
    }

    public void it_allows_if_none_match_wildcard_only_when_no_object_exists() {
        var condition = new ConditionalWritePrecondition(null, "*");
        match(condition.allows(Optional.empty())).shouldReturn(true);
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(false);
    }

    public void it_rejects_if_none_match_when_any_candidate_etag_matches() {
        var condition = new ConditionalWritePrecondition(null, "\"old-etag\", \"current-etag\"");
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(false);
        match(condition.allows(Optional.of("\"other-etag\""))).shouldReturn(true);
        match(condition.allows(Optional.empty())).shouldReturn(true);
    }

    public void it_uses_strong_if_match_and_weak_if_none_match_comparison() {
        var strongCondition = new ConditionalWritePrecondition("W/\"current-etag\"", null);
        match(strongCondition.allows(Optional.of("\"current-etag\""))).shouldReturn(false);

        var weakCondition = new ConditionalWritePrecondition(null, "W/\"current-etag\"");
        match(weakCondition.allows(Optional.of("\"current-etag\""))).shouldReturn(false);
    }

    public void it_rejects_blank_condition_headers_instead_of_disabling_the_precondition() {
        shouldThrow(IllegalArgumentException.class).during(() ->
                new ConditionalWritePrecondition(" ", null));
        shouldThrow(IllegalArgumentException.class).during(() ->
                new ConditionalWritePrecondition(null, "  "));
    }

    public void it_requires_if_match_and_if_none_match_to_both_allow_the_write() {
        var condition = new ConditionalWritePrecondition("\"current-etag\"", "\"other-etag\"");
        match(condition.allows(Optional.of("\"current-etag\""))).shouldReturn(true);

        var conflicting = new ConditionalWritePrecondition("\"current-etag\"", "\"current-etag\"");
        match(conflicting.allows(Optional.of("\"current-etag\""))).shouldReturn(false);
    }
}
