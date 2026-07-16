package com.example.magrathea.storageengine.fault.application;

/** Closed schema-1 local pipeline semantic points. */
public enum LocalFaultPointV1 {
    AFTER_SOURCE_CHECKSUM_BEFORE_PERSISTENCE,
    AFTER_TEMP_WRITE_BEFORE_PERSISTED_BYTE_VERIFICATION
}
