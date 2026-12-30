package com.example.magrathea.bootstrap.wave3;

import com.example.magrathea.bootstrap.ClusterNodeRuntime;
import com.example.magrathea.bootstrap.ClusterProfileProperties;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;

/**
 * Real OpenSSL X.509 mTLS PKI and dynamic localhost port allocator for 3-voter Ratis + gRPC
 * cluster verification suites (ADR 0135).
 */
public final class Wave3ClusterTestSupport {

    public static final NodeIdentity NODE_A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    public static final NodeIdentity NODE_B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");
    public static final NodeIdentity NODE_C = NodeIdentity.parse("33333333-3333-4333-8333-333333333333");
    public static final NodeIdentity NODE_D = NodeIdentity.parse("44444444-4444-4444-8444-444444444444");

    private static final DateTimeFormatter OPENSSL_TIME = DateTimeFormatter
            .ofPattern("yyyyMMddHHmmss'Z'").withZone(ZoneOffset.UTC);

    private Wave3ClusterTestSupport() {
    }

    public record CertMaterial(Path certificate, Path privateKey, Path caCertificate) {
    }

    public record NodeSpec(
            String name,
            NodeIdentity identity,
            int controlPort,
            int dataPort,
            String failureDomain,
            CertMaterial tls) {
    }

    public record ClusterFixture(
            Path root,
            Map<String, NodeSpec> nodes,
            Map<String, ClusterProfileProperties> propertiesByName) {

        List<String> springBootArgsFor(String nodeName, Path storageEngineRoot) throws IOException {
            Path catRoot = Files.createDirectories(storageEngineRoot.resolve("catalog"));
            Path polDir = Files.createDirectories(catRoot.resolve("policies"));
            Path devDir = Files.createDirectories(catRoot.resolve("devices"));
            Path dsDir = Files.createDirectories(catRoot.resolve("disksets"));
            Files.writeString(devDir.resolve("local-disk-0.yaml"), """
                    deviceId: "local-disk-0"
                    storagePath: "%s"
                    totalCapacityBytes: 10737418240
                    health: "HEALTHY"
                    failureDomain: "DISK"
                    """.formatted(storageEngineRoot));
            Files.writeString(dsDir.resolve("default-diskset.yaml"), """
                    diskSetId: "default-diskset"
                    failureDomain: "DISK"
                    deviceIds:
                      - "local-disk-0"
                    """);
            Files.writeString(polDir.resolve("standard.yaml"), """
                    policyId: "standard"
                    version: "1"
                    storageClassId: "STANDARD"
                    replication:
                      factor: 1
                    """);

            ClusterProfileProperties props = propertiesByName.get(nodeName);
            List<String> args = new ArrayList<>();
            args.add("--server.port=0");
            args.add("--admin.api.enabled=false");
            args.add("--webdav.api.enabled=false");
            args.add("--samba.vfs.enabled=false");
            args.add("--s3.security.enabled=false");
            args.add("--storage.engine.filesystem.root=" + storageEngineRoot);
            args.add("--storage.engine.policies.dir=" + polDir);
            args.add("--storage.engine.devices.dir=" + devDir);
            args.add("--storage.engine.disksets.dir=" + dsDir);
            args.add("--magrathea.cluster.node-id=" + props.getNodeId());
            args.add("--magrathea.cluster.topology-epoch=" + props.getTopologyEpoch());
            args.add("--magrathea.cluster.policy-epoch=" + props.getPolicyEpoch());
            args.add("--magrathea.cluster.roots.identity=" + props.getRoots().getIdentity());
            args.add("--magrathea.cluster.roots.ratis=" + props.getRoots().getRatis());
            args.add("--magrathea.cluster.roots.objects=" + props.getRoots().getObjects());
            args.add("--magrathea.cluster.roots.temporary=" + props.getRoots().getTemporary());
            args.add("--magrathea.cluster.roots.runtime=" + props.getRoots().getRuntime());
            args.add("--magrathea.cluster.tls.control.certificate="
                    + props.getTls().getControl().getCertificate());
            args.add("--magrathea.cluster.tls.control.private-key="
                    + props.getTls().getControl().getPrivateKey());
            args.add("--magrathea.cluster.tls.control.trust-certificate="
                    + props.getTls().getControl().getTrustCertificate());
            args.add("--magrathea.cluster.tls.data.certificate="
                    + props.getTls().getData().getCertificate());
            args.add("--magrathea.cluster.tls.data.private-key="
                    + props.getTls().getData().getPrivateKey());
            args.add("--magrathea.cluster.tls.data.trust-certificate="
                    + props.getTls().getData().getTrustCertificate());
            List<ClusterProfileProperties.Peer> peers = props.getPeers();
            for (int i = 0; i < peers.size(); i++) {
                ClusterProfileProperties.Peer peer = peers.get(i);
                String pfx = "--magrathea.cluster.peers[" + i + "].";
                args.add(pfx + "name=" + peer.getName());
                args.add(pfx + "id=" + peer.getId());
                args.add(pfx + "control-address=" + peer.getControlAddress());
                args.add(pfx + "data-address=" + peer.getDataAddress());
                args.add(pfx + "failure-domain=" + peer.getFailureDomain());
            }
            return args;
        }
    }

    public static ClusterFixture createThreeNodeFixture(Path root) throws Exception {
        Path pkiRoot = root.resolve("pki");
        CertMaterial certA = issueCertificate(pkiRoot, "A", NODE_A);
        CertMaterial certB = issueCertificate(pkiRoot, "B", NODE_B);
        CertMaterial certC = issueCertificate(pkiRoot, "C", NODE_C);

        Set<Integer> reserved = new HashSet<>();
        int controlA = allocateRatisServerPort(reserved);
        int controlB = allocateRatisServerPort(reserved);
        int controlC = allocateRatisServerPort(reserved);
        int dataA = allocateSinglePort(reserved);
        int dataB = allocateSinglePort(reserved);
        int dataC = allocateSinglePort(reserved);

        Map<String, NodeSpec> specs = new LinkedHashMap<>();
        specs.put("A", new NodeSpec("A", NODE_A, controlA, dataA, "zone-a", certA));
        specs.put("B", new NodeSpec("B", NODE_B, controlB, dataB, "zone-b", certB));
        specs.put("C", new NodeSpec("C", NODE_C, controlC, dataC, "zone-c", certC));

        Map<String, ClusterProfileProperties> propsMap = new LinkedHashMap<>();
        for (NodeSpec spec : specs.values()) {
            propsMap.put(spec.name(), buildNodeProperties(root, spec, specs.values()));
        }
        return new ClusterFixture(root, specs, propsMap);
    }

    public static ClusterNodeRuntime startRuntime(ClusterProfileProperties props) throws IOException {
        ClusterNodeRuntime runtime = new ClusterNodeRuntime(props);
        runtime.start();
        return runtime;
    }

    private static ClusterProfileProperties buildNodeProperties(
            Path root, NodeSpec self, Iterable<NodeSpec> all) throws IOException {
        ClusterProfileProperties props = new ClusterProfileProperties();
        props.setNodeId(self.name());
        props.setTopologyEpoch("topology-1");
        props.setPolicyEpoch("policy-1");

        Path nodeRoot = root.resolve("nodes").resolve(self.name());
        ClusterProfileProperties.Roots roots = new ClusterProfileProperties.Roots();
        roots.setIdentity(Files.createDirectories(nodeRoot.resolve("identity")));
        roots.setRatis(Files.createDirectories(nodeRoot.resolve("ratis")));
        roots.setObjects(Files.createDirectories(nodeRoot.resolve("objects")));
        roots.setTemporary(Files.createDirectories(nodeRoot.resolve("tmp")));
        roots.setRuntime(Files.createDirectories(nodeRoot.resolve("runtime")));
        props.setRoots(roots);

        ClusterProfileProperties.Material tlsMat = new ClusterProfileProperties.Material();
        tlsMat.setCertificate(self.tls().certificate());
        tlsMat.setPrivateKey(self.tls().privateKey());
        tlsMat.setTrustCertificate(self.tls().caCertificate());
        ClusterProfileProperties.Tls tls = new ClusterProfileProperties.Tls();
        tls.setControl(tlsMat);
        tls.setData(tlsMat);
        props.setTls(tls);

        List<ClusterProfileProperties.Peer> peers = new ArrayList<>();
        for (NodeSpec peerSpec : all) {
            ClusterProfileProperties.Peer peer = new ClusterProfileProperties.Peer();
            peer.setName(peerSpec.name());
            peer.setId(peerSpec.identity().toString());
            peer.setControlAddress("127.0.0.1:" + peerSpec.controlPort());
            peer.setDataAddress("127.0.0.1:" + peerSpec.dataPort());
            peer.setFailureDomain(peerSpec.failureDomain());
            peers.add(peer);
        }
        props.setPeers(peers);
        return props;
    }

    private static int allocateRatisServerPort(Set<Integer> reserved) throws IOException {
        for (int base = 34_500; base < 58_000; base += 17) {
            int serverPort = base;
            int clientPort = serverPort - 100;
            int adminPort = serverPort - 200;
            if (reserved.contains(serverPort)
                    || reserved.contains(clientPort)
                    || reserved.contains(adminPort)) {
                continue;
            }
            if (isPortFree(serverPort) && isPortFree(clientPort) && isPortFree(adminPort)) {
                reserved.add(serverPort);
                reserved.add(clientPort);
                reserved.add(adminPort);
                return serverPort;
            }
        }
        throw new IOException("Unable to allocate free Ratis server/client/admin port triplet");
    }

    public static int allocateSinglePort(Set<Integer> reserved) throws IOException {
        for (int attempt = 0; attempt < 100; attempt++) {
            try (ServerSocket socket = new ServerSocket()) {
                socket.setReuseAddress(true);
                socket.bind(new InetSocketAddress("127.0.0.1", 0));
                int port = socket.getLocalPort();
                if (reserved.add(port)) {
                    return port;
                }
            }
        }
        throw new IOException("Unable to allocate free TCP port");
    }

    private static boolean isPortFree(int port) {
        try (ServerSocket s = new ServerSocket()) {
            s.setReuseAddress(true);
            s.bind(new InetSocketAddress("127.0.0.1", port));
            return true;
        } catch (IOException busy) {
            return false;
        }
    }

    public static CertMaterial issueCertificate(
            Path pkiRoot, String name, NodeIdentity identity) throws Exception {
        Instant notBefore = Instant.parse("2020-01-01T00:00:00Z");
        Instant notAfter = Instant.parse("2099-01-01T00:00:00Z");
        Path ca = pkiRoot.resolve("ca");
        Files.createDirectories(ca.resolve("newcerts"));
        Path caKey = ca.resolve("ca.key");
        Path caCert = ca.resolve("ca.crt");
        if (!Files.exists(caCert)) {
            runOpenSsl("openssl", "req", "-x509", "-newkey", "rsa:2048",
                    "-nodes", "-days", "3650", "-subj", "/CN=Wave3 Cluster Test CA",
                    "-keyout", caKey.toString(), "-out", caCert.toString());
        }
        Path db = ca.resolve("index.txt");
        if (!Files.exists(db)) {
            Files.createFile(db);
        }
        Path serial = ca.resolve("serial");
        if (!Files.exists(serial)) {
            Files.writeString(serial, "1000\n");
        }

        Path nodeDir = pkiRoot.resolve("nodes").resolve(name);
        Files.createDirectories(nodeDir);
        Path key = nodeDir.resolve("tls.key");
        Path csr = nodeDir.resolve("tls.csr");
        Path crt = nodeDir.resolve("tls.crt");
        runOpenSsl("openssl", "req", "-new", "-newkey", "rsa:2048", "-nodes",
                "-subj", "/CN=" + name, "-keyout", key.toString(), "-out", csr.toString());

        Path cnf = nodeDir.resolve("openssl-ca.cnf");
        Files.writeString(cnf, """
                [ ca ]
                default_ca = CA_default
                [ CA_default ]
                database = %s
                new_certs_dir = %s
                certificate = %s
                private_key = %s
                serial = %s
                default_md = sha256
                default_days = 3650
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
                db.toAbsolutePath(),
                ca.resolve("newcerts").toAbsolutePath(),
                caCert.toAbsolutePath(),
                caKey.toAbsolutePath(),
                serial.toAbsolutePath(),
                identity,
                identity));
        runOpenSsl("openssl", "ca", "-batch", "-notext", "-config", cnf.toString(),
                "-extensions", "leaf_ext",
                "-startdate", OPENSSL_TIME.format(notBefore),
                "-enddate", OPENSSL_TIME.format(notAfter),
                "-in", csr.toString(), "-out", crt.toString());
        return new CertMaterial(crt, key, caCert);
    }

    private static void runOpenSsl(String... cmd) throws Exception {
        Process proc = new ProcessBuilder(cmd).redirectErrorStream(true).start();
        String output = new String(proc.getInputStream().readAllBytes());
        if (proc.waitFor() != 0) {
            throw new IOException(String.join(" ", cmd) + " failed: " + output);
        }
    }
}
