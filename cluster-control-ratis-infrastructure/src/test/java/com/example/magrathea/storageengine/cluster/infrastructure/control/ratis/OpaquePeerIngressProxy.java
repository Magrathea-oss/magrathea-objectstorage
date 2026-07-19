package com.example.magrathea.storageengine.cluster.infrastructure.control.ratis;

import com.example.magrathea.storageengine.cluster.application.NodeIdentity;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.Objects;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/** Test-only opaque TCP proxy for one target voter's peer-group ingress. */
final class OpaquePeerIngressProxy implements AutoCloseable {
    static final int BUFFER_BYTES = 65_536;
    static final int MAX_ACTIVE_CONNECTIONS = 8;
    static final int MAX_ACCEPTED_CONNECTIONS = 128;
    static final int MAX_PUMP_THREADS = MAX_ACTIVE_CONNECTIONS * 2;
    private static final Duration LIMIT = Duration.ofSeconds(5);

    enum Direction { SOURCE_TO_PEER }
    enum Mode { FORWARD, DISCARD }

    record ControlKey(String experiment, NodeIdentity peer, String ingress,
                      String directPeerEndpoint, int attempt, Direction direction) {
        ControlKey {
            if (experiment == null || experiment.isBlank() || peer == null
                    || ingress == null || ingress.isBlank()
                    || directPeerEndpoint == null || directPeerEndpoint.isBlank()
                    || attempt < 1 || direction != Direction.SOURCE_TO_PEER) {
                throw new IllegalArgumentException("complete target-ingress control is required");
            }
        }
    }

    record DirectionCounts(long forwardedChunks, long forwardedBytes,
                           long discardedChunks, long discardedBytes) { }

    record Snapshot(long selectedRoutes, long activatedRoutes, long restoredRoutes,
                    long acceptedConnections, long refusedConnections, long closedConnections,
                    int activeControls, int openListeners, int openSockets,
                    int activeConnections, int retainedChunks,
                    int maximumRetainedChunksPerPump, int maximumRetainedChunkBytes,
                    int executorThreads, int queuedTasks,
                    DirectionCounts sourceToPeer, DirectionCounts peerToSource) { }

    private final NodeIdentity peer;
    private final InetSocketAddress ingress;
    private final InetSocketAddress target;
    private final ServerSocket listener;
    private final Thread acceptThread;
    private final ThreadPoolExecutor pumps;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong nextConnectionId = new AtomicLong();
    private final AtomicLong selectedRoutes = new AtomicLong();
    private final AtomicLong activatedRoutes = new AtomicLong();
    private final AtomicLong restoredRoutes = new AtomicLong();
    private final AtomicLong acceptedConnections = new AtomicLong();
    private final AtomicLong refusedConnections = new AtomicLong();
    private final AtomicLong closedConnections = new AtomicLong();
    private final AtomicInteger openSockets = new AtomicInteger();
    private final AtomicInteger retainedChunks = new AtomicInteger();
    private final ConcurrentHashMap<Long, Connection> connections = new ConcurrentHashMap<>();
    private final MutableDirectionCounts upstream = new MutableDirectionCounts();
    private final MutableDirectionCounts downstream = new MutableDirectionCounts();
    private volatile Mode mode = Mode.FORWARD;
    private ControlKey activeControl;
    private ControlKey lastActivated;
    private ControlKey lastRestored;

    OpaquePeerIngressProxy(NodeIdentity peer, InetSocketAddress ingress,
                           InetSocketAddress target) throws IOException {
        this.peer = Objects.requireNonNull(peer, "peer");
        this.ingress = Objects.requireNonNull(ingress, "ingress");
        this.target = Objects.requireNonNull(target, "target");
        pumps = new ThreadPoolExecutor(MAX_PUMP_THREADS, MAX_PUMP_THREADS, 0L,
                TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(MAX_PUMP_THREADS),
                Thread.ofPlatform().name("req045-proxy-" + shortPeer(peer) + "-pump-", 0)
                        .factory(), new ThreadPoolExecutor.AbortPolicy());
        pumps.prestartAllCoreThreads();
        listener = new ServerSocket();
        listener.setReuseAddress(true);
        listener.bind(ingress, MAX_ACTIVE_CONNECTIONS);
        acceptThread = Thread.ofPlatform().name("req045-proxy-" + shortPeer(peer) + "-accept")
                .unstarted(this::acceptLoop);
        acceptThread.start();
    }

    synchronized boolean discard(ControlKey key) {
        requireExactRoute(key);
        if (key.equals(lastActivated)) return false;
        if (activeControl != null && !activeControl.equals(key)) {
            throw new IllegalArgumentException("another exact control owns this route");
        }
        if (activeControl == null && lastActivated != null && !lastActivated.equals(key)) {
            throw new IllegalArgumentException("closed route history rejects a conflict");
        }
        selectedRoutes.incrementAndGet();
        activeControl = key;
        lastActivated = key;
        mode = Mode.DISCARD;
        activatedRoutes.incrementAndGet();
        closeConnections();
        return true;
    }

    synchronized boolean restore(ControlKey key) {
        requireExactRoute(key);
        if (key.equals(lastRestored)) return false;
        if (activeControl == null || !activeControl.equals(key)) {
            throw new IllegalArgumentException("only the active exact control may restore the route");
        }
        closeConnections();
        mode = Mode.FORWARD;
        activeControl = null;
        lastRestored = key;
        restoredRoutes.incrementAndGet();
        return true;
    }

    synchronized void rejectConflict(ControlKey key) {
        requireExactRoute(key);
        if (activeControl == null || activeControl.equals(key)) {
            throw new IllegalArgumentException("test conflict must differ from the active control");
        }
        throw new IllegalArgumentException("conflicting route control rejected");
    }

    synchronized void resetEvidenceCounters() {
        selectedRoutes.set(0L);
        activatedRoutes.set(0L);
        restoredRoutes.set(0L);
        acceptedConnections.set(0L);
        refusedConnections.set(0L);
        closedConnections.set(0L);
        upstream.reset();
        downstream.reset();
    }

    Mode mode() { return mode; }

    String ingressEndpoint() { return endpoint(ingress); }

    String targetEndpoint() { return endpoint(target); }

    void closeConnections() {
        new ArrayList<>(connections.values()).forEach(Connection::close);
    }

    void awaitAcceptedAndForwarded() throws Exception {
        await(snapshot -> snapshot.acceptedConnections() > 0
                && snapshot.sourceToPeer().forwardedBytes() > 0
                && snapshot.peerToSource().forwardedBytes() > 0,
                "proxy did not accept and forward a peer connection");
    }

    void awaitDiscardedAfter(long acceptedBefore, long discardedBefore) throws Exception {
        await(snapshot -> snapshot.acceptedConnections() > acceptedBefore
                && snapshot.sourceToPeer().discardedBytes() > discardedBefore,
                "peer did not reconnect through DISCARD ingress");
    }

    void awaitNoConnections() throws Exception {
        await(snapshot -> snapshot.activeConnections() == 0,
                "peer proxy connections did not close");
    }

    Snapshot snapshot() {
        return new Snapshot(selectedRoutes.get(), activatedRoutes.get(), restoredRoutes.get(),
                acceptedConnections.get(), refusedConnections.get(), closedConnections.get(),
                activeControl == null ? 0 : 1, closed.get() ? 0 : 1, openSockets.get(),
                connections.size(), retainedChunks.get(), 1, BUFFER_BYTES,
                closed.get() ? 0 : pumps.getPoolSize(), pumps.getQueue().size(),
                upstream.snapshot(), downstream.snapshot());
    }

    private synchronized void requireExactRoute(ControlKey key) {
        Objects.requireNonNull(key, "key");
        if (!peer.equals(key.peer()) || !endpoint(ingress).equals(key.ingress())
                || !endpoint(target).equals(key.directPeerEndpoint())) {
            throw new IllegalArgumentException("control key does not name this fixed route");
        }
    }

    private void acceptLoop() {
        while (!closed.get()) {
            Socket source = null;
            Socket targetSocket = null;
            Connection connection = null;
            try {
                source = listener.accept();
                if (acceptedConnections.get() >= MAX_ACCEPTED_CONNECTIONS
                        || connections.size() >= MAX_ACTIVE_CONNECTIONS) {
                    refusedConnections.incrementAndGet();
                    closeSocket(source);
                    continue;
                }
                configure(source);
                targetSocket = new Socket();
                configure(targetSocket);
                targetSocket.connect(target, (int) LIMIT.toMillis());
                openSockets.addAndGet(2);
                connection = new Connection(nextConnectionId.incrementAndGet(),
                        source, targetSocket);
                connections.put(connection.id, connection);
                acceptedConnections.incrementAndGet();
                submit(connection, source, targetSocket, true);
                submit(connection, targetSocket, source, false);
            } catch (SocketException failure) {
                if (!closed.get()) refusedConnections.incrementAndGet();
                closeFailed(connection, source, targetSocket);
            } catch (IOException | RejectedExecutionException failure) {
                refusedConnections.incrementAndGet();
                closeFailed(connection, source, targetSocket);
            }
        }
    }

    private void submit(Connection connection, Socket source, Socket destination,
                        boolean sourceToPeer) {
        pumps.execute(() -> pump(connection, source, destination, sourceToPeer));
    }

    private void pump(Connection connection, Socket source, Socket destination,
                      boolean sourceToPeer) {
        retainedChunks.incrementAndGet();
        byte[] chunk = new byte[BUFFER_BYTES];
        try {
            InputStream input = source.getInputStream();
            OutputStream output = destination.getOutputStream();
            while (!closed.get() && !connection.closed.get()) {
                int count = input.read(chunk);
                if (count < 0) break;
                if (count == 0) continue;
                MutableDirectionCounts counts = sourceToPeer ? upstream : downstream;
                if (sourceToPeer && mode == Mode.DISCARD) {
                    counts.discardedChunks.incrementAndGet();
                    counts.discardedBytes.addAndGet(count);
                } else {
                    output.write(chunk, 0, count);
                    output.flush();
                    counts.forwardedChunks.incrementAndGet();
                    counts.forwardedBytes.addAndGet(count);
                }
            }
        } catch (IOException ignored) {
            // Socket closure is the bounded pump-unblocking mechanism.
        } finally {
            retainedChunks.decrementAndGet();
            connection.close();
        }
    }

    private void await(java.util.function.Predicate<Snapshot> condition,
                       String failureMessage) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (condition.test(snapshot())) return;
            TimeUnit.MILLISECONDS.sleep(10L);
        }
        throw new TimeoutException(failureMessage + " within five seconds");
    }

    private void closeFailed(Connection connection, Socket source, Socket targetSocket) {
        if (connection != null) connection.close();
        else {
            closeSocket(source);
            closeSocket(targetSocket);
        }
    }

    private static void configure(Socket socket) throws SocketException {
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(false);
        socket.setReceiveBufferSize(BUFFER_BYTES);
        socket.setSendBufferSize(BUFFER_BYTES);
    }

    private static void closeSocket(Socket socket) {
        if (socket == null) return;
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best-effort test teardown.
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        synchronized (this) {
            mode = Mode.FORWARD;
            activeControl = null;
        }
        try {
            listener.close();
        } catch (IOException ignored) {
            // Listener close unblocks accept.
        }
        closeConnections();
        pumps.shutdownNow();
        try {
            acceptThread.join(LIMIT.toMillis());
            if (!pumps.awaitTermination(LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("peer proxy pumps did not terminate");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("peer proxy teardown interrupted", interrupted);
        }
        if (acceptThread.isAlive()) {
            throw new AssertionError("peer proxy accept thread did not terminate");
        }
    }

    private final class Connection {
        private final long id;
        private final Socket source;
        private final Socket targetSocket;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Connection(long id, Socket source, Socket targetSocket) {
            this.id = id;
            this.source = source;
            this.targetSocket = targetSocket;
        }

        private void close() {
            if (!closed.compareAndSet(false, true)) return;
            closeSocket(source);
            closeSocket(targetSocket);
            openSockets.addAndGet(-2);
            closedConnections.incrementAndGet();
            connections.remove(id, this);
        }
    }

    private static final class MutableDirectionCounts {
        private final AtomicLong forwardedChunks = new AtomicLong();
        private final AtomicLong forwardedBytes = new AtomicLong();
        private final AtomicLong discardedChunks = new AtomicLong();
        private final AtomicLong discardedBytes = new AtomicLong();

        private DirectionCounts snapshot() {
            return new DirectionCounts(forwardedChunks.get(), forwardedBytes.get(),
                    discardedChunks.get(), discardedBytes.get());
        }

        private void reset() {
            forwardedChunks.set(0L);
            forwardedBytes.set(0L);
            discardedChunks.set(0L);
            discardedBytes.set(0L);
        }
    }

    private static String endpoint(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }

    private static String shortPeer(NodeIdentity peer) {
        String value = peer.toString();
        if (value.startsWith("11111111")) return "1";
        if (value.startsWith("22222222")) return "2";
        if (value.startsWith("33333333")) return "3";
        throw new IllegalArgumentException("unknown fixed peer");
    }
}
