package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.storageengine.domain.valueobject.ManifestId;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ManifestAccessFenceTest {

    @Test
    void activeReaderDefersExclusiveRetirementAndRetiringGenerationRejectsNewReaders() {
        ManifestAccessFence fence = new ManifestAccessFence();
        ManifestId manifestId = ManifestId.generate();

        ManifestAccessFence.ReadLease lease = fence.tryAcquire(manifestId).orElseThrow();
        assertEquals(1, fence.activeReaders(manifestId.value()));
        assertFalse(fence.beginRetirement(manifestId.value()));

        lease.close();
        lease.close();
        assertEquals(0, fence.activeReaders(manifestId.value()));
        assertTrue(fence.beginRetirement(manifestId.value()));
        assertTrue(fence.tryAcquire(manifestId).isEmpty());

        fence.finishRetirement(manifestId.value());
        ManifestAccessFence.ReadLease reacquired = fence.tryAcquire(manifestId).orElseThrow();
        reacquired.close();
    }
}
