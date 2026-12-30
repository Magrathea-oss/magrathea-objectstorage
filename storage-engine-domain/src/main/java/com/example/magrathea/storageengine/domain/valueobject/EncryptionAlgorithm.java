package com.example.magrathea.storageengine.domain.valueobject;

public enum EncryptionAlgorithm {
    SSE_S3,
    SSE_KMS,
    AES_GCM,
    ML_KEM_768_AES_256_GCM,
    ML_KEM_1024_AES_256_GCM;

    /**
     * Returns {@code true} strictly for NIST FIPS 203/204 Post-Quantum storage-policy algorithms
     * ({@code ML-KEM-768 + ML-DSA-65} and {@code ML-KEM-1024 + ML-DSA-87} wrapping AES-256-GCM).
     */
    public boolean isPostQuantum() {
        return this == ML_KEM_768_AES_256_GCM || this == ML_KEM_1024_AES_256_GCM;
    }

    /**
     * Returns {@code true} for physical storage-policy {@code CRYPT} pipeline algorithms
     * (classical {@code AES_GCM} or Post-Quantum {@code ML_KEM_*_AES_256_GCM}), as distinct from
     * S3 HTTP request-driven SSE markers ({@code SSE_S3}, {@code SSE_KMS}).
     */
    public boolean isStoragePolicyCrypt() {
        return this == AES_GCM || isPostQuantum();
    }
}
