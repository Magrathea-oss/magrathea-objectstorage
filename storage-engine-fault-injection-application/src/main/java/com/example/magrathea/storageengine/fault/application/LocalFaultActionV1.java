package com.example.magrathea.storageengine.fault.application;

/** Closed schema-1 actions; replica-frame mutation intentionally is not represented. */
public enum LocalFaultActionV1 {
    FLIP_SOURCE_BIT,
    CORRUPT_UNPUBLISHED_TEMP_BYTE
}
