package com.example.magrathea.storageengine.cluster.application;

import java.util.List;

/** Bounded committed-part page for one multipart upload. */
public record MultipartPartPage(
        String uploadId,
        List<ClusterMultipartPart> parts,
        Integer nextExclusiveCursor,
        boolean terminal,
        long encodedResponseBytes) {
    public MultipartPartPage(
            String uploadId,
            List<ClusterMultipartPart> parts,
            Integer nextExclusiveCursor,
            boolean terminal) {
        this(uploadId, parts, nextExclusiveCursor, terminal, 0);
    }

    public MultipartPartPage {
        if (uploadId == null || uploadId.isBlank()) {
            throw new IllegalArgumentException("multipart part page upload ID is required");
        }
        parts = List.copyOf(parts);
        if (encodedResponseBytes < 0
                || encodedResponseBytes > MultipartPartPageQuery.MAXIMUM_ENCODED_BYTES) {
            throw new IllegalArgumentException(
                    "multipart part page encoded response exceeds its byte bound");
        }
        if (parts.size() > MultipartPartPageQuery.MAXIMUM_LIMIT) {
            throw new IllegalArgumentException("multipart part page exceeds the hard limit");
        }
        for (int index = 1; index < parts.size(); index++) {
            if (parts.get(index - 1).partNumber() >= parts.get(index).partNumber()) {
                throw new IllegalArgumentException(
                        "multipart part page must be strictly ordered by part number");
            }
        }
        if (parts.isEmpty()) {
            if (!terminal || nextExclusiveCursor != null) {
                throw new IllegalArgumentException(
                        "an empty multipart part page must be terminal and have no cursor");
            }
        } else if (!Integer.valueOf(parts.get(parts.size() - 1).partNumber())
                .equals(nextExclusiveCursor)) {
            throw new IllegalArgumentException(
                    "multipart part cursor must identify its last part");
        }
    }
}
