package com.example.magrathea.s3api.cucumber.requirements;

import com.example.magrathea.storageengine.domain.valueobject.ChunkId;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Path;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

class Phase3StorageEventRecorderTest {

    private static final ChunkId CHUNK_ID = ChunkId.of(
        UUID.fromString("11111111-1111-4111-8111-111111111111"));

    @Test
    void inactiveRecorderDoesNotRetainReadPathCallbacks() {
        Phase3StorageEventRecorder recorder = new Phase3StorageEventRecorder();

        emitReadCallbacks(recorder);

        assertThat(recorder.readObservations()).isEmpty();
    }

    @Test
    void explicitScenarioObservationRetainsReadPathCallbacks(@TempDir Path storageRoot) {
        Phase3StorageEventRecorder recorder = new Phase3StorageEventRecorder();
        recorder.observe(storageRoot);

        emitReadCallbacks(recorder);

        assertThat(recorder.readObservations())
            .extracting(Phase3StorageEventRecorder.ReadObservation::kind)
            .containsExactly("requested", "verified", "emitted", "demand");
        recorder.reset();
        emitReadCallbacks(recorder);
        assertThat(recorder.readObservations()).isEmpty();
    }

    private static void emitReadCallbacks(Phase3StorageEventRecorder recorder) {
        recorder.chunkReadRequested("correlation", 0, CHUNK_ID);
        recorder.chunkVerified("correlation", 0, CHUNK_ID);
        recorder.responseChunkEmitted("correlation", 0, CHUNK_ID);
        recorder.downstreamRequested("correlation", 1);
    }
}
