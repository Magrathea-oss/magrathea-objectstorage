package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.observability.InMemoryStorageSpanRecorder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** Composes span-recorder health only for an explicitly configured bounded recorder. */
@Configuration(proxyBeanMethods = false)
@Profile("storage-engine")
public class SpanRecorderHealthConfiguration {

    static final String ENABLED_PROPERTY =
            "storage.observability.in-memory-span-recorder.enabled";

    @Bean
    @ConditionalOnProperty(name = ENABLED_PROPERTY, havingValue = "true")
    InMemoryStorageSpanRecorder inMemoryStorageSpanRecorder() {
        return new InMemoryStorageSpanRecorder();
    }

    @Bean
    @ConditionalOnProperty(name = ENABLED_PROPERTY, havingValue = "true")
    SpanRecorderHealthSystemTask localStorageSpanRecorderHealthTask(
            InMemoryStorageSpanRecorder recorder) {
        return new SpanRecorderHealthSystemTask(recorder.retentionSource());
    }
}
