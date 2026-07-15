package com.example.magrathea.storageengine.cluster.application;

/** Consensus-owned lifecycle of one exact retired EC artifact cleanup. */
public enum EcCleanupState {
    READY,
    CLAIMED,
    DELETION_AUTHORIZED,
    SUCCEEDED,
    BLOCKED
}
