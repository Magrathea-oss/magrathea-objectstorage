package com.example.magrathea.cluster.data.grpc.ep10;

import com.example.magrathea.cluster.data.grpc.FileLocalArtifactStore;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaClient;
import com.example.magrathea.cluster.data.grpc.GrpcReplicaServer;
import com.example.magrathea.cluster.data.grpc.ReplicaTlsConfig;
import com.example.magrathea.cluster.data.grpc.ReplicaTransferMetrics;
import com.example.magrathea.storageengine.cluster.application.LocalArtifactPort;
import com.example.magrathea.storageengine.cluster.application.NodeIdentity;
import com.example.magrathea.storageengine.cluster.application.RepairJobId;
import com.example.magrathea.storageengine.cluster.application.TransferRequest;
import com.example.magrathea.storageengine.cluster.application.TransferResult;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.MessageDigest;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.*;

class GrpcReplicaClientAsyncRepairTest {

    private static final NodeIdentity NODE_A = NodeIdentity.parse("11111111-1111-4111-8111-111111111111");
    private static final NodeIdentity NODE_B = NodeIdentity.parse("22222222-2222-4222-8222-222222222222");

    @TempDir
    Path tempDir;

    @Test
    void repairReadsExecuteDiskWritesOnDedicatedWorkerWithoutBlockingSiblingHealthRpc() throws Exception {
        byte[] payload = new byte[196_625];
        for (int i = 0; i < payload.length; i++) {
            payload[i] = (byte) ((i * 29 + 7) % 251);
        }
        byte[] sha256 = MessageDigest.getInstance("SHA-256").digest(payload);

        TestCertificateAuthority ca = new TestCertificateAuthority(tempDir.resolve("pki"));
        TestCertificateAuthority.Material matA = ca.create("A", NODE_A);
        TestCertificateAuthority.Material matB = ca.create("B", NODE_B);

        FileLocalArtifactStore serverStore = new FileLocalArtifactStore(
            tempDir.resolve("server/objects"), tempDir.resolve("server/tmp"), NODE_B);
        try (LocalArtifactPort.IncomingSink incoming = serverStore.beginIncoming("seed-op", "repair-async-1")) {
            for (int off = 0; off < payload.length; off += GrpcReplicaServer.FRAME_BYTES) {
                int len = Math.min(GrpcReplicaServer.FRAME_BYTES, payload.length - off);
                incoming.accept(ByteBuffer.wrap(Arrays.copyOfRange(payload, off, off + len)));
            }
            incoming.publish();
        }

        ReplicaTransferMetrics metrics = new ReplicaTransferMetrics();
        ReplicaTlsConfig serverTls = new ReplicaTlsConfig(
            matB.certificate(), matB.key(), matB.ca(), NODE_B, Set.of(NODE_A));
        ReplicaTlsConfig clientTls = new ReplicaTlsConfig(
            matA.certificate(), matA.key(), matA.ca(), NODE_A, Set.of(NODE_B));

        try (GrpcReplicaServer server = new GrpcReplicaServer(
                 new InetSocketAddress("127.0.0.1", 0), serverTls, serverStore, metrics, Duration.ZERO).start();
             GrpcReplicaClient client = new GrpcReplicaClient(
                 new InetSocketAddress("127.0.0.1", server.port()), clientTls, NODE_B)) {

            FileLocalArtifactStore repairStore = new FileLocalArtifactStore(
                tempDir.resolve("client/objects"), tempDir.resolve("client/tmp"), NODE_A);
            TransferRequest readReq = new TransferRequest(
                "repair-read-op", "repair-async-1", NODE_A, payload.length, sha256,
                "topo-1", "pol-1", Duration.ofSeconds(10));
            LocalArtifactPort.RepairSink delegate = repairStore.beginRepair(
                readReq, new LocalArtifactPort.RepairToken(new RepairJobId("job-async-1"), 1));

            CountDownLatch firstWriteBlocked = new CountDownLatch(1);
            CountDownLatch releaseFirstWrite = new CountDownLatch(1);
            List<String> observedThreads = new CopyOnWriteArrayList<>();
            java.util.concurrent.atomic.AtomicInteger inFlightAccepts = new java.util.concurrent.atomic.AtomicInteger();
            java.util.concurrent.atomic.AtomicInteger maxConcurrentAccepts = new java.util.concurrent.atomic.AtomicInteger();

            LocalArtifactPort.RepairSink slowObservedSink = new LocalArtifactPort.RepairSink() {
                @Override
                public void accept(long offset, ByteBuffer bytes) throws IOException {
                    int active = inFlightAccepts.incrementAndGet();
                    maxConcurrentAccepts.accumulateAndGet(active, Math::max);
                    try {
                        observedThreads.add(Thread.currentThread().getName());
                        if (offset == 0L) {
                            firstWriteBlocked.countDown();
                            try {
                                assertTrue(releaseFirstWrite.await(5, TimeUnit.SECONDS),
                                    "Timed out waiting for health probe while first frame disk write was paused");
                            } catch (InterruptedException e) {
                                Thread.currentThread().interrupt();
                                throw new IOException("interrupted", e);
                            }
                        }
                        delegate.accept(offset, bytes);
                    } finally {
                        inFlightAccepts.decrementAndGet();
                    }
                }

                @Override
                public TransferResult verify() throws IOException {
                    observedThreads.add(Thread.currentThread().getName());
                    return delegate.verify();
                }

                @Override
                public TransferResult publishVerified() throws IOException {
                    return delegate.publishVerified();
                }

                @Override
                public void abort() {
                    delegate.abort();
                }

                @Override
                public void close() throws IOException {
                    delegate.close();
                }
            };

            CompletableFuture<TransferResult> transferFuture =
                client.read(readReq, slowObservedSink).toCompletableFuture();
            assertTrue(firstWriteBlocked.await(5, TimeUnit.SECONDS),
                "First frame should arrive and enter replica-repair-writer");

            // Issue a sibling health RPC over the exact same channel while disk write is blocked!
            boolean healthy = client.health(Duration.ofSeconds(2))
                .toCompletableFuture()
                .get(2, TimeUnit.SECONDS);
            assertTrue(healthy, "Sibling health RPC must complete promptly while disk repair writer is blocked");

            releaseFirstWrite.countDown();
            TransferResult completed = transferFuture.get(10, TimeUnit.SECONDS);
            slowObservedSink.publishVerified();
            slowObservedSink.close();

            assertEquals(payload.length, completed.durableLength());
            assertArrayEquals(payload, Files.readAllBytes(repairStore.publishedPath("repair-async-1")));
            assertEquals(1, maxConcurrentAccepts.get(),
                "Serialized one-frame demand must never overlap disk accept calls");
            assertTrue(metrics.readyGatedFrames() >= 4,
                "Server must stream 4 readiness-gated 64 KiB frames for 196625-byte artifact");
            assertFalse(observedThreads.isEmpty());
            for (String threadName : observedThreads) {
                assertTrue(threadName.startsWith("replica-repair-writer-"),
                    "RepairSink I/O must run exclusively on replica-repair-writer, never on gRPC/Netty callback: "
                        + threadName);
            }
        }
    }
}
