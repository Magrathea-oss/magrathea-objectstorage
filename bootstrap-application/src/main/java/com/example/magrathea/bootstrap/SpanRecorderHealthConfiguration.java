package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.observability.InMemoryStorageSpanRecorder;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.context.annotation.Profile;

/** Composes span-recorder health only for an explicitly configured bounded recorder. */
@Configuration(proxyBeanMethods = false)
@Profile("storage-engine")
public class SpanRecorderHealthConfiguration {

    @Bean
    @ConditionalOnBean(InMemoryStorageSpanRecorder.class)
    SpanRecorderHealthSystemTask localStorageSpanRecorderHealthTask(
            InMemoryStorageSpanRecorder recorder) {
        return new SpanRecorderHealthSystemTask(recorder.retentionSource());
    }
}
