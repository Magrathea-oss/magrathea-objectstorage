package com.example.magrathea.storageengine.fault.application;

/** Closed additive schema-1 byte actions. */
public enum LocalFaultActionV1 {
    FLIP_SOURCE_BIT,
    CORRUPT_UNPUBLISHED_TEMP_BYTE,
    MUTATE_REPLICA_FRAME_BYTE
}
