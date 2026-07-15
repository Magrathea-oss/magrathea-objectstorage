package com.example.magrathea.storageengine.cluster.application;

/** Consensus-visible physical layout of one current object generation. */
public enum ClusterStorageLayout {
    WHOLE_OBJECT_REPLICATED,
    EC_4_2,
    EC_PARAMETERIZED
}
