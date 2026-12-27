package com.example.magrathea.objectstore.reactive.repository.application;

import com.example.magrathea.objectstore.domain.valueobject.ObjectVersionEntry;

import java.util.List;

/**
 * One bounded lexicographically ordered page of {@link ObjectVersionEntry} records,
 * along with S3 continuation markers when truncated.
 */
public record S3ObjectVersionPage(
        List<ObjectVersionEntry> entries,
        boolean truncated,
        String nextKeyMarker,
        String nextVersionIdMarker) {

    public S3ObjectVersionPage {
        entries = entries == null ? List.of() : List.copyOf(entries);
    }

    public static S3ObjectVersionPage empty() {
        return new S3ObjectVersionPage(List.of(), false, null, null);
    }
}
