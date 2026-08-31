package com.example.magrathea.bootstrap;

import com.example.magrathea.storageengine.infrastructure.filesystem.FileSystemCertificateHealthTask;

import java.nio.file.Path;
import java.util.List;
import java.util.Objects;

/** Maps the node's existing mounted public mTLS files into one immutable health catalog. */
public final class ClusterCertificateHealthCatalog {

    private ClusterCertificateHealthCatalog() {
    }

    public static List<FileSystemCertificateHealthTask.CertificateBinding> bindings(
            ClusterProfileProperties properties) {
        ClusterProfileProperties.Tls tls = Objects.requireNonNull(
                Objects.requireNonNull(properties, "properties must not be null").getTls(),
                "cluster TLS configuration must not be null");
        ClusterProfileProperties.Material control = Objects.requireNonNull(
                tls.getControl(), "cluster control TLS material must not be null");
        ClusterProfileProperties.Material data = Objects.requireNonNull(
                tls.getData(), "cluster data TLS material must not be null");
        return List.of(
                binding("cluster-control-leaf", control.getCertificate()),
                binding("cluster-control-trust", control.getTrustCertificate()),
                binding("cluster-data-leaf", data.getCertificate()),
                binding("cluster-data-trust", data.getTrustCertificate()));
    }

    private static FileSystemCertificateHealthTask.CertificateBinding binding(
            String stableId,
            Path path) {
        return new FileSystemCertificateHealthTask.CertificateBinding(
                stableId,
                Objects.requireNonNull(path,
                        "configured public certificate path must not be null"));
    }
}
