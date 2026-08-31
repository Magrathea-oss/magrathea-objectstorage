package com.example.magrathea.objectstorage.repository.storageengine.adapter;

import com.example.magrathea.objectstore.domain.aggregate.Bucket;
import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.UploadId;
import com.example.magrathea.objectstore.reactive.repository.application.MultipartUploadMaintenanceRepository;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;

class MultipartUploadStateStoreAuthorityTest {

    @TempDir
    Path root;

    @Test
    void exactAuthorityProbeDistinguishesAbsenceUnreadableAndPresent() throws Exception {
        MultipartUploadStateStore store = new MultipartUploadStateStore(root);
        UploadId uploadId = UploadId.of("authorityprobe");

        assertEquals(MultipartUploadMaintenanceRepository.AuthorityEvidence.ABSENT,
                store.inspectAuthority(uploadId));

        Path committedPath = root.resolve(DurableJson.encode(uploadId.value()) + ".json");
        Files.writeString(committedPath, "not-readable-as-a-committed-upload");
        assertEquals(MultipartUploadMaintenanceRepository.AuthorityEvidence.UNREADABLE,
                store.inspectAuthority(uploadId));

        store.save(MultipartUpload.restore(
                MultipartUpload.Id.of("aggregate-authorityprobe"),
                Bucket.Id.of("authority-bucket"),
                ObjectKey.of("authority-bucket", "objects/probe.bin"),
                uploadId, Instant.EPOCH, List.of(), false, false));
        assertEquals(MultipartUploadMaintenanceRepository.AuthorityEvidence.PRESENT,
                store.inspectAuthority(uploadId));
    }
}
