package com.example.magrathea.storageengine.cluster.application;

import java.util.List;

/** Bounded multipart-upload page in ascending upload-ID order. */
public record MultipartUploadPage(
        List<ClusterMultipartUploadSummary> uploads,
        String nextExclusiveCursor,
        boolean terminal,
        long encodedResponseBytes) {
    public MultipartUploadPage(
            List<ClusterMultipartUploadSummary> uploads,
            String nextExclusiveCursor,
            boolean terminal) {
        this(uploads, nextExclusiveCursor, terminal, 0);
    }

    public MultipartUploadPage {
        uploads = List.copyOf(uploads);
        if (encodedResponseBytes < 0
                || encodedResponseBytes > MultipartUploadPageQuery.MAXIMUM_ENCODED_BYTES) {
            throw new IllegalArgumentException(
                    "multipart upload page encoded response exceeds its byte bound");
        }
        if (uploads.size() > MultipartUploadPageQuery.MAXIMUM_LIMIT) {
            throw new IllegalArgumentException("multipart page exceeds the hard limit");
        }
        if (uploads.isEmpty()) {
            if (!terminal || nextExclusiveCursor != null) {
                throw new IllegalArgumentException(
                        "an empty multipart page must be terminal and have no cursor");
            }
        } else {
            for (int index = 1; index < uploads.size(); index++) {
                if (uploads.get(index - 1).uploadId()
                        .compareTo(uploads.get(index).uploadId()) >= 0) {
                    throw new IllegalArgumentException(
                            "multipart page uploads must be strictly ordered by upload ID");
                }
            }
            String lastUploadId = uploads.get(uploads.size() - 1).uploadId();
            if (!lastUploadId.equals(nextExclusiveCursor)) {
                throw new IllegalArgumentException(
                        "multipart page cursor must identify its last upload");
            }
        }
    }
}
