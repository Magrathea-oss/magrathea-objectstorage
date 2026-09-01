package com.example.magrathea.cluster.control.ratis.ep10;

import com.example.magrathea.storageengine.cluster.application.NodeIdentity;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/** Test-only OpenSSL fixture generator; production Ratis configuration only consumes mounted files. */
public final class TestCertificateAuthority {
    private static final DateTimeFormatter OPENSSL_TIME = DateTimeFormatter
            .ofPattern("yyyyMMddHHmmss'Z'").withZone(ZoneOffset.UTC);
    private final Path root;

    public TestCertificateAuthority(Path root) {
        this.root = root;
    }

    public Material create(String name, NodeIdentity identity) throws Exception {
        Path ca = root.resolve("ca");
        Files.createDirectories(ca);
        Path caKey = ca.resolve("ca.key");
        Path caCertificate = ca.resolve("ca.crt");
        if (!Files.exists(caCertificate)) {
            run("openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2",
                    "-subj", "/CN=EP10 Ratis Test CA", "-keyout", caKey.toString(), "-out", caCertificate.toString());
        }
        Path node = root.resolve("nodes").resolve(name);
        Files.createDirectories(node);
        Path key = node.resolve("tls.key");
        Path request = node.resolve("tls.csr");
        Path certificate = node.resolve("tls.crt");
        Path extensions = node.resolve("tls.ext");
        Files.writeString(extensions, "basicConstraints=CA:FALSE\nkeyUsage=digitalSignature,keyEncipherment\n"
                + "extendedKeyUsage=serverAuth,clientAuth\nsubjectAltName=URI:urn:magrathea:node:"
                + identity + ",DNS:" + identity + ",DNS:localhost,IP:127.0.0.1\n");
        run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=" + name,
                "-keyout", key.toString(), "-out", request.toString());
        run("openssl", "x509", "-req", "-days", "2", "-in", request.toString(), "-CA",
                caCertificate.toString(), "-CAkey", caKey.toString(), "-CAcreateserial", "-extfile",
                extensions.toString(), "-out", certificate.toString());
        return new Material(certificate, key, caCertificate);
    }

    /** Issues a test leaf for a deterministic signed-observation interval. */
    public Material create(
            String name,
            NodeIdentity identity,
            Instant notBefore,
            Instant notAfter) throws Exception {
        if (notBefore == null || notAfter == null
                || !notAfter.isAfter(notBefore)) {
            throw new IllegalArgumentException(
                    "test certificate validity interval is invalid");
        }
        Path ca = root.resolve("ca");
        Files.createDirectories(ca.resolve("newcerts"));
        Path caKey = ca.resolve("ca.key");
        Path caCertificate = ca.resolve("ca.crt");
        if (!Files.exists(caCertificate)) {
            run("openssl", "req", "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "2", "-subj",
                    "/CN=EP10 Ratis Test CA", "-keyout", caKey.toString(),
                    "-out", caCertificate.toString());
        }
        Path database = ca.resolve("index.txt");
        if (!Files.exists(database)) Files.createFile(database);
        Path serial = ca.resolve("serial");
        if (!Files.exists(serial)) Files.writeString(serial, "1000\n");

        Path node = root.resolve("nodes").resolve(name);
        Files.createDirectories(node);
        Path key = node.resolve("tls.key");
        Path request = node.resolve("tls.csr");
        Path certificate = node.resolve("tls.crt");
        run("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                "-subj", "/CN=" + name, "-keyout", key.toString(),
                "-out", request.toString());

        Path configuration = node.resolve("openssl-ca.cnf");
        Files.writeString(configuration, """
                [ ca ]
                default_ca = CA_default
                [ CA_default ]
                database = %s
                new_certs_dir = %s
                certificate = %s
                private_key = %s
                serial = %s
                default_md = sha256
                default_days = 2
                policy = policy_any
                unique_subject = no
                copy_extensions = none
                [ policy_any ]
                commonName = supplied
                [ leaf_ext ]
                basicConstraints = critical,CA:FALSE
                keyUsage = critical,digitalSignature,keyEncipherment
                extendedKeyUsage = serverAuth,clientAuth
                subjectAltName = URI:urn:magrathea:node:%s,DNS:%s,DNS:localhost,IP:127.0.0.1
                """.formatted(
                        database.toAbsolutePath(),
                        ca.resolve("newcerts").toAbsolutePath(),
                        caCertificate.toAbsolutePath(),
                        caKey.toAbsolutePath(), serial.toAbsolutePath(),
                        identity, identity));
        run("openssl", "ca", "-batch", "-notext", "-config",
                configuration.toString(), "-extensions", "leaf_ext",
                "-startdate", OPENSSL_TIME.format(notBefore), "-enddate",
                OPENSSL_TIME.format(notAfter), "-in", request.toString(),
                "-out", certificate.toString());
        return new Material(certificate, key, caCertificate);
    }

    private static void run(String... command) throws Exception {
        Process process = new ProcessBuilder(command).redirectErrorStream(true).start();
        String output = new String(process.getInputStream().readAllBytes());
        if (process.waitFor() != 0) {
            throw new IOException(String.join(" ", command) + " failed: " + output);
        }
    }

    public record Material(Path certificate, Path key, Path ca) { }
}
