package spec.com.example.magrathea.objectstore.domain.valueobject;

import com.example.magrathea.objectstore.domain.valueobject.BucketTaggingConfiguration;
import java.util.LinkedHashMap;
import java.util.Map;

public class BucketTaggingConfigurationSpec extends BucketTaggingConfigurationSpecSupport {
    public void it_owns_an_immutable_snapshot_of_exact_bucket_tags() {
        shouldBeARecord();

        var suppliedTags = new LinkedHashMap<String, String>();
        suppliedTags.put("env", "test");
        var tagging = new BucketTaggingConfiguration(suppliedTags);

        suppliedTags.put("env", "changed");
        suppliedTags.put("owner", "operations");
        match(tagging.tags()).shouldReturn(Map.of("env", "test"));
        shouldThrow(UnsupportedOperationException.class).during(() ->
                tagging.tags().put("owner", "operations"));
    }

    public void it_accepts_50_bucket_tags_at_the_s3_unicode_character_limits() {
        var tags = new LinkedHashMap<String, String>();
        tags.put("😀".repeat(128), "😀".repeat(256));
        for (int index = 1; index < 50; index++) {
            tags.put("bucket-key-" + index, "bucket-value-" + index);
        }

        var configuration = new BucketTaggingConfiguration(tags);

        match(configuration.tags().size()).shouldReturn(50);
        match(configuration.tags().keySet().iterator().next().codePointCount(
            0, configuration.tags().keySet().iterator().next().length())).shouldReturn(128);
        match(configuration.tags().values().iterator().next().codePointCount(
            0, configuration.tags().values().iterator().next().length())).shouldReturn(256);
    }

    public void it_rejects_a_51st_bucket_tag() {
        var tags = new LinkedHashMap<String, String>();
        for (int index = 1; index <= 51; index++) {
            tags.put("bucket-key-" + index, "bucket-value-" + index);
        }

        shouldThrow(IllegalArgumentException.class).during(
            () -> new BucketTaggingConfiguration(tags));
    }

    public void it_rejects_a_bucket_tag_key_longer_than_128_unicode_characters() {
        var key = "😀".repeat(129);

        shouldThrow(IllegalArgumentException.class).during(
            () -> new BucketTaggingConfiguration(Map.of(key, "value")));
    }

    public void it_rejects_a_bucket_tag_value_longer_than_256_unicode_characters() {
        var value = "😀".repeat(257);

        shouldThrow(IllegalArgumentException.class).during(
            () -> new BucketTaggingConfiguration(Map.of("key", value)));
    }
}
