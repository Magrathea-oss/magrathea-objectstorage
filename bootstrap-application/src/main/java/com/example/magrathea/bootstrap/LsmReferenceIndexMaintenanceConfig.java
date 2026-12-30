package com.example.magrathea.bootstrap;

import com.example.magrathea.objectstore.reactive.repository.application.S3ReferenceIndexCompactionPort;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

/**
 * Registers zero-jitter background LSM SSTable compaction for the primary object-reference and
 * secondary metadata indexes on {@link SystemHealthMaintenanceCoordinator}.
 */
@Configuration(proxyBeanMethods = false)
public class LsmReferenceIndexMaintenanceConfig {

    public static final String TASK_ID = "local-lsm-reference-index-compaction";

    @Bean
    @ConditionalOnBean(S3ReferenceIndexCompactionPort.class)
    SystemHealthTask localLsmReferenceIndexCompactionTask(S3ReferenceIndexCompactionPort compactionPort) {
        return new SystemHealthTask() {
            @Override
            public String id() {
                return TASK_ID;
            }

            @Override
            public int order() {
                return 68;
            }

            @Override
            public Mono<Result> run(Context context) {
                if (context.foregroundBusy()) {
                    return Mono.just(new Result(
                        TASK_ID,
                        "COMPLETED",
                        0,
                        0,
                        0,
                        1,
                        0,
                        0,
                        false,
                        "NONE",
                        "NONE"));
                }
                return compactionPort.compactReferenceIndexes()
                    .map(report -> {
                        long scanned = Math.min(
                            context.maximumRecords(),
                            Math.max(0L, (long) report.primarySstablesBefore() + report.secondarySstablesBefore()));
                        long mergedAway = Math.max(0L, report.primarySstablesBefore() - report.primarySstablesAfter())
                            + Math.max(0L, report.secondarySstablesBefore() - report.secondarySstablesAfter());
                        long deleted = Math.min(context.maximumDeletions(), mergedAway);
                        return new Result(
                            TASK_ID,
                            "COMPLETED",
                            scanned,
                            0,
                            deleted,
                            0,
                            0,
                            0,
                            false,
                            "NONE",
                            "NONE");
                    });
            }
        };
    }
}
