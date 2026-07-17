package com.example.magrathea.cluster.control.ratis.reqcluster044;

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
import java.util.List;
import java.util.Map;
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

/** Test-only opaque TCP forwarding seam; it has no TLS or Ratis dependency. */
final class OpaqueRatisIngressProxy implements AutoCloseable {
    static final int BUFFER_BYTES = 65_536;
    static final int MAX_ACTIVE_CONNECTIONS = 2;
    static final int MAX_ACCEPTED_CONNECTIONS = 24;
    static final int MAX_PUMP_THREADS = MAX_ACTIVE_CONNECTIONS * 2;
    private static final Duration LIMIT = Duration.ofSeconds(5);

    enum Direction { COORDINATOR_TO_VOTER, VOTER_TO_COORDINATOR }
    enum Mode { FORWARD, DISCARD }

    record ControlKey(String experiment, String operation, int attempt, NodeIdentity peer,
                      String ingress, String directPeerEndpoint, Direction direction) {
        ControlKey {
            if (experiment == null || experiment.isBlank() || operation == null || operation.isBlank()
                    || attempt < 1 || peer == null || ingress == null || ingress.isBlank()
                    || directPeerEndpoint == null || directPeerEndpoint.isBlank()
                    || direction != Direction.COORDINATOR_TO_VOTER) {
                throw new IllegalArgumentException("complete coordinator ingress control is required");
            }
        }
    }

    record DirectionCounts(long forwardedChunks, long forwardedBytes,
                           long discardedChunks, long discardedBytes) { }

    record Snapshot(long selectedRoutes, long activatedRoutes, long restoredRoutes,
                    long acceptedConnections, long refusedConnections, long closedConnections,
                    int activeControls, int openListeners, int openSockets,
                    int activeConnections, int retainedChunks, int maximumRetainedChunksPerPump,
                    int maximumRetainedChunkBytes, int executorThreads, int queuedTasks,
                    DirectionCounts coordinatorToVoter, DirectionCounts voterToCoordinator) { }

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

    OpaqueRatisIngressProxy(NodeIdentity peer, InetSocketAddress ingress,
                            InetSocketAddress target) throws IOException {
        this.peer = Objects.requireNonNull(peer, "peer");
        this.ingress = Objects.requireNonNull(ingress, "ingress");
        this.target = Objects.requireNonNull(target, "target");
        pumps = new ThreadPoolExecutor(MAX_PUMP_THREADS, MAX_PUMP_THREADS, 0L,
                TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(MAX_PUMP_THREADS),
                Thread.ofPlatform().name("req044-proxy-" + shortPeer(peer) + "-pump-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        pumps.prestartAllCoreThreads();
        listener = new ServerSocket();
        listener.setReuseAddress(true);
        listener.bind(ingress, MAX_ACTIVE_CONNECTIONS);
        acceptThread = Thread.ofPlatform().name("req044-proxy-" + shortPeer(peer) + "-accept")
                .unstarted(this::acceptLoop);
        acceptThread.start();
    }

    synchronized boolean discard(ControlKey key) {
        requireExactRoute(key);
        if (key.equals(lastActivated)) return false;
        if (activeControl != null && !activeControl.equals(key)) {
            throw new IllegalArgumentException("another exact control already owns this route");
        }
        if (activeControl == null && lastActivated != null && !lastActivated.equals(key)) {
            throw new IllegalArgumentException("closed route history rejects a conflicting control");
        }
        selectedRoutes.incrementAndGet();
        activeControl = key;
        lastActivated = key;
        mode = Mode.DISCARD;
        activatedRoutes.incrementAndGet();
        return true;
    }

    synchronized boolean restore(ControlKey key) {
        requireExactRoute(key);
        if (key.equals(lastRestored)) return false;
        if (activeControl == null || !activeControl.equals(key)) {
            throw new IllegalArgumentException("only the active exact control may restore the route");
        }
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

    Mode mode() { return mode; }
    int port() { return listener.getLocalPort(); }
    InetSocketAddress target() { return target; }

    void closeConnections() {
        new ArrayList<>(connections.values()).forEach(Connection::close);
    }

    void awaitNoConnections() throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (connections.isEmpty()) return;
            TimeUnit.MILLISECONDS.sleep(2L);
        }
        throw new TimeoutException("proxy connections did not close within five seconds");
    }

    void awaitAccepted(long minimum) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (acceptedConnections.get() >= minimum) return;
            TimeUnit.MILLISECONDS.sleep(2L);
        }
        throw new TimeoutException("proxy did not accept the bounded connection count");
    }

    Snapshot snapshot() {
        return new Snapshot(selectedRoutes.get(), activatedRoutes.get(), restoredRoutes.get(),
                acceptedConnections.get(), refusedConnections.get(), closedConnections.get(),
                activeControl == null ? 0 : 1, closed.get() ? 0 : 1, openSockets.get(),
                connections.size(), retainedChunks.get(), 1, BUFFER_BYTES, pumps.getPoolSize(),
                pumps.getQueue().size(), upstream.snapshot(), downstream.snapshot());
    }

    private synchronized void requireExactRoute(ControlKey key) {
        Objects.requireNonNull(key, "key");
        if (!peer.equals(key.peer()) || !endpoint(ingress).equals(key.ingress())
                || !key.directPeerEndpoint().equals("127.0.0.1:" + (19_800 + nodeNumber(peer)))) {
            throw new IllegalArgumentException("control key does not name this exact fixed route");
        }
    }

    private void acceptLoop() {
        while (!closed.get()) {
            Socket coordinator = null;
            Socket voter = null;
            Connection connection = null;
            try {
                coordinator = listener.accept();
                if (acceptedConnections.get() >= MAX_ACCEPTED_CONNECTIONS
                        || connections.size() >= MAX_ACTIVE_CONNECTIONS) {
                    refusedConnections.incrementAndGet();
                    closeSocket(coordinator);
                    continue;
                }
                configure(coordinator);
                voter = new Socket();
                configure(voter);
                voter.connect(target, (int) LIMIT.toMillis());
                openSockets.addAndGet(2);
                connection = new Connection(nextConnectionId.incrementAndGet(), coordinator, voter);
                connections.put(connection.id, connection);
                acceptedConnections.incrementAndGet();
                submit(connection, coordinator, voter, Direction.COORDINATOR_TO_VOTER);
                submit(connection, voter, coordinator, Direction.VOTER_TO_COORDINATOR);
            } catch (SocketException failure) {
                if (!closed.get()) refusedConnections.incrementAndGet();
                if (connection != null) connection.close();
                else { closeSocket(coordinator); closeSocket(voter); }
            } catch (IOException | RejectedExecutionException failure) {
                refusedConnections.incrementAndGet();
                if (connection != null) connection.close();
                else { closeSocket(coordinator); closeSocket(voter); }
            }
        }
    }

    private void submit(Connection connection, Socket source, Socket destination,
                        Direction direction) {
        pumps.execute(() -> pump(connection, source, destination, direction));
    }

    private void pump(Connection connection, Socket source, Socket destination,
                      Direction direction) {
        retainedChunks.incrementAndGet();
        byte[] chunk = new byte[BUFFER_BYTES];
        try {
            InputStream input = source.getInputStream();
            OutputStream output = destination.getOutputStream();
            while (!closed.get() && !connection.closed.get()) {
                int count = input.read(chunk);
                if (count < 0) break;
                if (count == 0) continue;
                MutableDirectionCounts counts = direction == Direction.COORDINATOR_TO_VOTER
                        ? upstream : downstream;
                if (direction == Direction.COORDINATOR_TO_VOTER && mode == Mode.DISCARD) {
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
            // Closing either opaque stream is the bounded pump-unblocking mechanism.
        } finally {
            retainedChunks.decrementAndGet();
            connection.close();
        }
    }

    private static void configure(Socket socket) throws SocketException {
        socket.setTcpNoDelay(true);
        socket.setKeepAlive(false);
        socket.setReceiveBufferSize(BUFFER_BYTES);
        socket.setSendBufferSize(BUFFER_BYTES);
    }

    private void closeSocket(Socket socket) {
        if (socket == null) return;
        try { socket.close(); }
        catch (IOException ignored) { /* best-effort close */ }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        synchronized (this) {
            mode = Mode.FORWARD;
            activeControl = null;
        }
        try { listener.close(); }
        catch (IOException ignored) { /* listener close unblocks accept */ }
        closeConnections();
        pumps.shutdownNow();
        try {
            acceptThread.join(LIMIT.toMillis());
            if (!pumps.awaitTermination(LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("proxy pumps did not terminate within five seconds");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("proxy teardown interrupted", interrupted);
        }
        if (acceptThread.isAlive()) {
            throw new AssertionError("proxy accept thread did not terminate within five seconds");
        }
    }

    private final class Connection {
        private final long id;
        private final Socket coordinator;
        private final Socket voter;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Connection(long id, Socket coordinator, Socket voter) {
            this.id = id;
            this.coordinator = coordinator;
            this.voter = voter;
        }

        private void close() {
            if (!closed.compareAndSet(false, true)) return;
            closeSocket(coordinator);
            closeSocket(voter);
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
    }

    private static String endpoint(InetSocketAddress address) {
        return address.getHostString() + ":" + address.getPort();
    }

    private static String shortPeer(NodeIdentity peer) { return Integer.toString(nodeNumber(peer)); }

    private static int nodeNumber(NodeIdentity peer) {
        String value = peer.toString();
        if (value.startsWith("11111111")) return 1;
        if (value.startsWith("22222222")) return 2;
        if (value.startsWith("33333333")) return 3;
        throw new IllegalArgumentException("unknown fixed peer");
    }
}
