package com.example.magrathea.bootstrap.lifecycle;

import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Primary;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;

/** Clock override available only to the isolated lifecycle acceptance process. */
@TestConfiguration(proxyBeanMethods = false)
public class S3LifecycleAcceptanceClockConfiguration {

    @Bean
    @Primary
    Clock acceptanceObjectClock(
            @Value("${magrathea.acceptance.object-clock:2026-10-20T12:00:00Z}") String instant) {
        if ("system".equalsIgnoreCase(instant)) {
            return Clock.systemUTC();
        }
        return Clock.fixed(Instant.parse(instant), ZoneOffset.UTC);
    }
}
