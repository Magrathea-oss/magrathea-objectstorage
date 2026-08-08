package com.example.magrathea.s3api.adapter.web;

import com.example.magrathea.objectstore.domain.aggregate.MultipartUpload;
import com.example.magrathea.objectstore.domain.valueobject.ObjectKey;
import com.example.magrathea.objectstore.domain.valueobject.PartNumber;

/** Namespace reserved for adapter-managed objects that must never be exposed as user objects. */
final class S3InternalObjectKeys {
    static final String PREFIX = ".magrathea-internal/";
    private static final String MULTIPART_PREFIX = PREFIX + "multipart/";

    private S3InternalObjectKeys() {
    }

    static ObjectKey multipartPart(MultipartUpload upload, PartNumber partNumber) {
        return ObjectKey.of(upload.key().bucket(), MULTIPART_PREFIX
                + upload.uploadId().value() + "/part-" + partNumber.value());
    }

    static boolean isInternal(ObjectKey key) {
        return key.key().startsWith(PREFIX);
    }

    static boolean isInternal(String key) {
        return key != null && key.startsWith(PREFIX);
    }
}
