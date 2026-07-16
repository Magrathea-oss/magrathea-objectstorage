package com.example.magrathea.storageengine.fault.application;

/** Closed additive schema-1 byte semantic points. */
public enum LocalFaultPointV1 {
    AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
    AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION,
    AFTER_REPLICA_FRAME_RECEIVE_BEFORE_SINK_VERIFICATION
}
