package spec.com.example.magrathea.objectstore.domain.valueobject;

import com.example.magrathea.objectstore.domain.valueobject.ObjectTaggingConfiguration;

import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;

public class ObjectTaggingConfigurationSpec extends ObjectTaggingConfigurationSpecSupport {
    public void it_accepts_the_s3_limit_of_ten_object_tags() {
        var tags = IntStream.rangeClosed(1, 10)
            .boxed()
            .collect(Collectors.toMap(index -> "key-" + index, index -> "value-" + index));

        var configuration = new ObjectTaggingConfiguration(tags);

        match(configuration.tags().size()).shouldReturn(10);
    }

    public void it_rejects_an_eleventh_object_tag() {
        var tags = IntStream.rangeClosed(1, 11)
            .boxed()
            .collect(Collectors.toMap(index -> "key-" + index, index -> "value-" + index));

        shouldThrow(IllegalArgumentException.class).during(
            () -> new ObjectTaggingConfiguration(tags));
    }

    public void it_accepts_128_key_and_256_value_unicode_characters() {
        var key = "😀".repeat(128);
        var value = "😀".repeat(256);

        var configuration = new ObjectTaggingConfiguration(Map.of(key, value));

        match(configuration.tags().keySet().iterator().next().codePointCount(0, key.length()))
            .shouldReturn(128);
        match(configuration.tags().get(key).codePointCount(0, value.length()))
            .shouldReturn(256);
    }

    public void it_rejects_an_object_tag_key_longer_than_128_unicode_characters() {
        var key = "😀".repeat(129);

        shouldThrow(IllegalArgumentException.class).during(
            () -> new ObjectTaggingConfiguration(Map.of(key, "value")));
    }

    public void it_rejects_an_object_tag_value_longer_than_256_unicode_characters() {
        var value = "😀".repeat(257);

        shouldThrow(IllegalArgumentException.class).during(
            () -> new ObjectTaggingConfiguration(Map.of("key", value)));
    }
}
