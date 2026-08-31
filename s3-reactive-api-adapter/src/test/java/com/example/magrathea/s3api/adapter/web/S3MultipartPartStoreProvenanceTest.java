package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.valueobject.PartNumber;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.core.io.buffer.DefaultDataBufferFactory;
import reactor.core.publisher.Flux;
import reactor.test.StepVerifier;

import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.Optional;

import static org.assertj.core.api.Assertions.assertThat;

class S3MultipartPartStoreProvenanceTest {

    @TempDir
    Path temp;

    @Test
    void staleProvenanceCannotDeleteAForegroundReplacement() throws Exception {
        Path parts = temp.resolve("parts");
        Path provenance = temp.resolve("provenance");
        UploadId uploadId = UploadId.of("staleprovenance");
        var clock = Clock.fixed(Instant.parse("2026-09-01T00:00:00Z"),
                ZoneOffset.UTC);
        var oldProcess = new S3MultipartPartStore(
                parts, provenance, clock, "oldprocess");
        save(oldProcess, uploadId, 1, "first");
        S3MultipartPartStore.OrphanProvenance stale = oldProcess
                .currentProvenance(uploadId).orElseThrow();

        var currentProcess = new S3MultipartPartStore(
                parts, provenance, clock, "currentprocess");
        save(currentProcess, uploadId, 2, "replacement");
        S3MultipartPartStore.OrphanProvenance current = currentProcess
                .currentProvenance(uploadId).orElseThrow();

        assertThat(current.mutationToken()).isNotEqualTo(stale.mutationToken());
        StepVerifier.create(currentProcess.cleanupOrphanPage(
                        stale, 8, Instant.now().plusSeconds(30), () -> false))
                .assertNext(page -> {
                    assertThat(page.deleted()).isZero();
                    assertThat(page.incomplete()).isTrue();
                    assertThat(page.stopReason()).isEqualTo("PROVENANCE_CHANGED");
                })
                .verifyComplete();
        assertThat(Files.readString(parts.resolve(uploadId.value())
                .resolve("part-2.bin"))).isEqualTo("replacement");
        assertThat(currentProcess.currentProvenance(uploadId)).contains(current);
    }

    @Test
    void provenanceDeletionIsChargedAfterEmptyDirectoryRemoval() throws Exception {
        Path parts = temp.resolve("parts-budget");
        Path provenance = temp.resolve("provenance-budget");
        UploadId uploadId = UploadId.of("deletionbudget");
        var oldProcess = new S3MultipartPartStore(
                parts, provenance,
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), "oldprocess");
        save(oldProcess, uploadId, 1, "one");
        save(oldProcess, uploadId, 2, "two");
        S3MultipartPartStore.OrphanProvenance expected = oldProcess
                .currentProvenance(uploadId).orElseThrow();
        var recovered = new S3MultipartPartStore(
                parts, provenance, Clock.systemUTC(), "newprocess");

        StepVerifier.create(recovered.cleanupOrphanPage(
                        expected, 2, Instant.now().plusSeconds(30), () -> false))
                .assertNext(page -> {
                    assertThat(page.deleted()).isEqualTo(2);
                    assertThat(page.incomplete()).isTrue();
                    assertThat(page.stopReason()).isEqualTo("DELETION_LIMIT");
                })
                .verifyComplete();
        assertThat(Files.exists(parts.resolve(uploadId.value()))).isFalse();
        assertThat(recovered.currentProvenance(uploadId)).contains(expected);

        StepVerifier.create(recovered.cleanupOrphanPage(
                        expected, 1, Instant.now().plusSeconds(30), () -> false))
                .assertNext(page -> {
                    assertThat(page.deleted()).isEqualTo(1);
                    assertThat(page.incomplete()).isFalse();
                    assertThat(page.stopReason()).isEqualTo("NONE");
                })
                .verifyComplete();
        assertThat(recovered.currentProvenance(uploadId)).isEmpty();
        assertThat(Files.exists(provenance)).isTrue();
    }

    @Test
    void canonicalPageRetainsOnlyItsOfferAndOneContinuation() {
        Path parts = temp.resolve("parts-page");
        Path provenance = temp.resolve("provenance-page");
        var store = new S3MultipartPartStore(
                parts, provenance,
                Clock.fixed(Instant.EPOCH, ZoneOffset.UTC), "pageprocess");
        save(store, UploadId.of("uploada"), 1, "a");
        save(store, UploadId.of("uploadb"), 1, "b");
        save(store, UploadId.of("uploadc"), 1, "c");
        save(store, UploadId.of("uploadd"), 1, "d");

        assertThat(store.findProvenancePageAfter(Optional.empty(), 3))
                .extracting(value -> value.uploadId().value())
                .containsExactly("uploada", "uploadb", "uploadc");
        assertThat(store.findProvenancePageAfter(
                        Optional.of(UploadId.of("uploadb")), 3))
                .extracting(value -> value.uploadId().value())
                .containsExactly("uploadc", "uploadd");
    }

    private static void save(
            S3MultipartPartStore store,
            UploadId uploadId,
            int partNumber,
            String value) {
        var buffer = new DefaultDataBufferFactory().wrap(
                value.getBytes(StandardCharsets.UTF_8));
        StepVerifier.create(store.savePart(
                        uploadId, PartNumber.of(partNumber), Flux.just(buffer)))
                .expectNextCount(1)
                .verifyComplete();
    }
}
