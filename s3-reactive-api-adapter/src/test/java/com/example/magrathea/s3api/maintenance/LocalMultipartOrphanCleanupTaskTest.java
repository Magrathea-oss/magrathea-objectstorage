package com.example.magrathea.s3api.maintenance;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import com.example.magrathea.s3api.adapter.web.MultipartUploadAccessFence;
import com.example.magrathea.s3api.adapter.web.S3MultipartPartStore;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Duration;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class LocalMultipartOrphanCleanupTaskTest {

    @TempDir
    Path temp;

    @Test
    void unreadableCommittedStateFailsClosedBeforeAnyDeletion() {
        Path parts = temp.resolve("parts");
        Path provenance = temp.resolve("provenance");
        UploadId uploadId = UploadId.of("unreadablestate");
        var prior = new S3MultipartPartStore(
                parts, provenance,
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), "oldprocess");
        var body = new DefaultDataBufferFactory().wrap(
                "uncommitted".getBytes(StandardCharsets.UTF_8));
        StepVerifier.create(prior.savePart(
                        uploadId, PartNumber.of(1), Flux.just(body)))
                .expectNextCount(1)
                .verifyComplete();

        var recovered = new S3MultipartPartStore(
                parts, provenance, Clock.systemUTC(), "newprocess");
        var provider = new LocalMultipartOrphanCleanupTask(
                unreadableAuthority(), recovered,
                new MultipartUploadAccessFence(), temp,
                Duration.ofDays(7),
                Clock.fixed(Instant.parse("2026-09-16T00:00:00Z"),
                        ZoneOffset.UTC));

        StepVerifier.create(provider.runPage(
                        new LocalMultipartOrphanCleanupTask.OrphanCleanupBudget(
                                2, 2, Instant.now().plusSeconds(30), () -> false)))
                .assertNext(page -> {
                    assertThat(page.scanned()).isEqualTo(1);
                    assertThat(page.deleted()).isZero();
                    assertThat(page.failed()).isEqualTo(1);
                    assertThat(page.incomplete()).isTrue();
                    assertThat(page.stopReason())
                            .isEqualTo("STATE_AUTHORITY_UNREADABLE");
                    assertThat(page.nextCursor()).isEmpty();
                })
                .verifyComplete();

        assertThat(Files.isRegularFile(parts.resolve(uploadId.value())
                .resolve("part-1.bin"))).isTrue();
        assertThat(recovered.currentProvenance(uploadId)).isPresent();
        assertThat(provider.cursorPresent()).isFalse();
    }

    private static MultipartUploadMaintenanceRepository unreadableAuthority() {
        return new MultipartUploadMaintenanceRepository() {
            @Override
            public Flux<MultipartUpload> findMaintenancePageAfter(
                    Optional<UploadId> afterExclusive, long limit) {
                return Flux.empty();
            }

            @Override
            public Mono<ExpiryClaim> claimExpired(
                    UploadId uploadId, Instant cutoffExclusive) {
                return Mono.just(ExpiryClaim.notFound());
            }

            @Override
            public Mono<AuthorityEvidence> inspectAuthority(UploadId uploadId) {
                return Mono.just(AuthorityEvidence.UNREADABLE);
            }
        };
    }
}
