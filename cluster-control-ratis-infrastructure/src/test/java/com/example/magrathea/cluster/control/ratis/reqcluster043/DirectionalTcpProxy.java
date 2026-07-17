package com.example.magrathea.cluster.control.ratis.reqcluster043;

import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.net.ServerSocket;
import java.net.Socket;
import java.net.SocketException;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Lifecycle-owned test TCP proxy. It copies opaque bytes and deliberately has no TLS, HTTP/2,
 * gRPC, protobuf, or application-frame dependency.
 */
final class DirectionalTcpProxy implements AutoCloseable {
    static final int BUFFER_BYTES = 65_536;
    static final int MAX_ACTIVE_CONNECTIONS = 2;
    static final int MAX_ACCEPTED_CONNECTIONS = 8;
    static final int MAX_PUMP_THREADS = MAX_ACTIVE_CONNECTIONS * 2;
    private static final Duration LIMIT = Duration.ofSeconds(5);

    enum Direction { A_TO_TARGET, TARGET_TO_A }
    enum Mode { FORWARD, DISCARD }

    record Binding(String operation, int attempt, long connectionId, Direction direction) {
        Binding {
            if (operation == null || operation.isBlank() || attempt < 1 || connectionId < 1
                    || direction == null) {
                throw new IllegalArgumentException("complete proxy binding is required");
            }
        }
    }

    record DirectionCounts(long forwardedBytes, long forwardedChunks,
                           long discardedBytes, long discardedChunks) { }

    record Snapshot(long acceptedConnections, long refusedConnections, long closedConnections,
                    long activatedDirections, long releasedDirections, int activeDirections,
                    int openSockets, int activeConnections, int retainedChunks,
                    int maximumRetainedChunksPerPump, int maximumRetainedChunkBytes,
                    int executorThreads, int queuedTasks,
                    Map<Direction, DirectionCounts> directions) { }

    private final String targetName;
    private final InetSocketAddress target;
    private final ServerSocket listener;
    private final Thread acceptThread;
    private final ThreadPoolExecutor pumps;
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicLong nextConnectionId = new AtomicLong();
    private final AtomicLong acceptedConnections = new AtomicLong();
    private final AtomicLong refusedConnections = new AtomicLong();
    private final AtomicLong closedConnections = new AtomicLong();
    private final AtomicLong activatedDirections = new AtomicLong();
    private final AtomicLong releasedDirections = new AtomicLong();
    private final AtomicInteger openSockets = new AtomicInteger();
    private final AtomicInteger retainedChunks = new AtomicInteger();
    private final ConcurrentHashMap<Long, Connection> connections = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<Direction, Binding> activeBindings = new ConcurrentHashMap<>();
    private final Set<Binding> activationHistory = ConcurrentHashMap.newKeySet();
    private final Set<Binding> releaseHistory = ConcurrentHashMap.newKeySet();
    private final Set<Direction> pacedDirections = ConcurrentHashMap.newKeySet();
    private final EnumMap<Direction, MutableDirectionCounts> directionCounts =
            new EnumMap<>(Direction.class);

    DirectionalTcpProxy(String targetName, InetSocketAddress listen, InetSocketAddress target)
            throws IOException {
        if (targetName == null || targetName.isBlank()) {
            throw new IllegalArgumentException("target name is required");
        }
        this.targetName = targetName;
        this.target = target;
        for (Direction direction : Direction.values()) {
            directionCounts.put(direction, new MutableDirectionCounts());
        }
        pumps = new ThreadPoolExecutor(MAX_PUMP_THREADS, MAX_PUMP_THREADS,
                0L, TimeUnit.MILLISECONDS, new ArrayBlockingQueue<>(MAX_PUMP_THREADS),
                Thread.ofPlatform().name("req043-proxy-" + targetName + "-pump-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        pumps.prestartAllCoreThreads();
        listener = new ServerSocket();
        listener.setReuseAddress(true);
        listener.bind(listen, MAX_ACTIVE_CONNECTIONS);
        openSockets.incrementAndGet();
        acceptThread = Thread.ofPlatform().name("req043-proxy-" + targetName + "-accept")
                .unstarted(this::acceptLoop);
        acceptThread.start();
    }

    String targetName() { return targetName; }
    int port() { return listener.getLocalPort(); }

    long awaitAccepted(long minimum) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            if (acceptedConnections.get() >= minimum) return acceptedConnections.get();
            TimeUnit.MILLISECONDS.sleep(2);
        }
        throw new TimeoutException("proxy accept did not complete within five seconds");
    }

    long onlyLiveConnectionId() {
        List<Long> live = connections.entrySet().stream()
                .filter(entry -> !entry.getValue().closed.get())
                .map(Map.Entry::getKey).sorted().toList();
        if (live.size() != 1) {
            throw new AssertionError("expected exactly one live connection for " + targetName
                    + " but found " + live.size());
        }
        return live.getFirst();
    }

    void pace(Direction direction) {
        pacedDirections.add(direction);
    }

    boolean activate(Binding binding) {
        requireLive(binding);
        if (activationHistory.contains(binding)) return false;
        boolean conflictingHistory = activationHistory.stream().anyMatch(previous ->
                previous.connectionId() == binding.connectionId()
                        && previous.direction() == binding.direction()
                        && !previous.equals(binding));
        if (conflictingHistory) {
            throw new IllegalArgumentException("connection direction is bound to another exact operation");
        }
        Binding existing = activeBindings.putIfAbsent(binding.direction(), binding);
        if (existing != null) {
            if (existing.equals(binding)) return false;
            throw new IllegalArgumentException("direction is already bound to another exact operation");
        }
        if (!activationHistory.add(binding)) {
            activeBindings.remove(binding.direction(), binding);
            return false;
        }
        activatedDirections.incrementAndGet();
        return true;
    }

    boolean release(Binding binding) {
        if (releaseHistory.contains(binding)) return false;
        Binding existing = activeBindings.get(binding.direction());
        if (existing == null) {
            if (activationHistory.contains(binding)) return false;
            throw new IllegalArgumentException("unknown exact binding cannot be released");
        }
        if (!existing.equals(binding)) {
            throw new IllegalArgumentException("conflicting exact binding cannot release direction");
        }
        if (!activeBindings.remove(binding.direction(), binding)) return false;
        if (!releaseHistory.add(binding)) return false;
        releasedDirections.incrementAndGet();
        return true;
    }

    Mode mode(long connectionId, Direction direction) {
        Binding binding = activeBindings.get(direction);
        return binding != null && binding.connectionId() == connectionId ? Mode.DISCARD : Mode.FORWARD;
    }

    void closeConnection(long connectionId) {
        Connection connection = connections.get(connectionId);
        if (connection != null) connection.close();
    }

    void awaitConnectionClosed(long connectionId) throws Exception {
        long end = System.nanoTime() + LIMIT.toNanos();
        while (System.nanoTime() < end) {
            Connection connection = connections.get(connectionId);
            if (connection == null || connection.closed.get()) return;
            TimeUnit.MILLISECONDS.sleep(2);
        }
        throw new TimeoutException("proxy connection did not close within five seconds");
    }

    Snapshot snapshot() {
        EnumMap<Direction, DirectionCounts> copied = new EnumMap<>(Direction.class);
        directionCounts.forEach((direction, counts) -> copied.put(direction, counts.snapshot()));
        int liveConnections = (int) connections.values().stream()
                .filter(connection -> !connection.closed.get()).count();
        return new Snapshot(acceptedConnections.get(), refusedConnections.get(),
                closedConnections.get(), activatedDirections.get(), releasedDirections.get(),
                activeBindings.size(), openSockets.get(), liveConnections, retainedChunks.get(),
                1, BUFFER_BYTES, pumps.getPoolSize(), pumps.getQueue().size(), Map.copyOf(copied));
    }

    private void requireLive(Binding binding) {
        Connection connection = connections.get(binding.connectionId());
        if (connection == null || connection.closed.get()) {
            throw new IllegalArgumentException("binding names no live accepted connection");
        }
    }

    private void acceptLoop() {
        while (!closed.get()) {
            Socket client = null;
            Socket server = null;
            Connection connection = null;
            try {
                client = listener.accept();
                if (acceptedConnections.get() >= MAX_ACCEPTED_CONNECTIONS
                        || liveConnectionCount() >= MAX_ACTIVE_CONNECTIONS) {
                    refusedConnections.incrementAndGet();
                    closeSocket(client);
                    continue;
                }
                configure(client);
                server = new Socket();
                configure(server);
                server.connect(target, (int) LIMIT.toMillis());
                openSockets.addAndGet(2);
                long connectionId = nextConnectionId.incrementAndGet();
                connection = new Connection(connectionId, client, server);
                connections.put(connectionId, connection);
                acceptedConnections.incrementAndGet();
                submit(connection, client, server, Direction.A_TO_TARGET);
                submit(connection, server, client, Direction.TARGET_TO_A);
            } catch (SocketException failure) {
                if (!closed.get()) refusedConnections.incrementAndGet();
                if (connection != null) connection.close();
                else {
                    closeSocket(client);
                    closeSocket(server);
                }
            } catch (IOException | RejectedExecutionException failure) {
                refusedConnections.incrementAndGet();
                if (connection != null) connection.close();
                else {
                    closeSocket(client);
                    closeSocket(server);
                }
            }
        }
    }

    private int liveConnectionCount() {
        return (int) connections.values().stream().filter(value -> !value.closed.get()).count();
    }

    private void submit(Connection connection, Socket source, Socket destination,
                        Direction direction) {
        pumps.execute(() -> pump(connection, source, destination, direction));
    }

    private void pump(Connection connection, Socket source, Socket destination,
                      Direction direction) {
        retainedChunks.incrementAndGet();
        byte[] reusableChunk = new byte[BUFFER_BYTES];
        try {
            InputStream input = source.getInputStream();
            OutputStream output = destination.getOutputStream();
            while (!closed.get() && !connection.closed.get()) {
                int count = input.read(reusableChunk);
                if (count < 0) break;
                if (count == 0) continue;
                MutableDirectionCounts counts = directionCounts.get(direction);
                if (mode(connection.id, direction) == Mode.DISCARD) {
                    counts.discardedBytes.addAndGet(count);
                    counts.discardedChunks.incrementAndGet();
                } else {
                    output.write(reusableChunk, 0, count);
                    output.flush();
                    counts.forwardedBytes.addAndGet(count);
                    counts.forwardedChunks.incrementAndGet();
                    if (pacedDirections.contains(direction)) TimeUnit.MILLISECONDS.sleep(5);
                }
            }
        } catch (IOException ignored) {
            // Socket closure is the bounded pump-unblocking mechanism.
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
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
        try {
            socket.close();
        } catch (IOException ignored) {
            // Best-effort close after an unsuccessful accept/connect path.
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        try {
            listener.close();
        } catch (IOException ignored) {
            // Closing the listener is only used to unblock accept.
        }
        openSockets.decrementAndGet();
        new ArrayList<>(connections.values()).forEach(Connection::close);
        pumps.shutdownNow();
        try {
            acceptThread.join(LIMIT.toMillis());
            if (!pumps.awaitTermination(LIMIT.toMillis(), TimeUnit.MILLISECONDS)) {
                throw new AssertionError("proxy pumps did not terminate within five seconds");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError("proxy teardown was interrupted", interrupted);
        }
        if (acceptThread.isAlive()) {
            throw new AssertionError("proxy accept thread did not terminate within five seconds");
        }
    }

    private final class Connection {
        private final long id;
        private final Socket client;
        private final Socket server;
        private final AtomicBoolean closed = new AtomicBoolean();

        private Connection(long id, Socket client, Socket server) {
            this.id = id;
            this.client = client;
            this.server = server;
        }

        private void close() {
            if (!closed.compareAndSet(false, true)) return;
            for (Map.Entry<Direction, Binding> entry : new ArrayList<>(activeBindings.entrySet())) {
                Binding binding = entry.getValue();
                if (binding.connectionId() == id
                        && activeBindings.remove(entry.getKey(), binding)
                        && releaseHistory.add(binding)) {
                    releasedDirections.incrementAndGet();
                }
            }
            closeSocket(client);
            closeSocket(server);
            openSockets.addAndGet(-2);
            closedConnections.incrementAndGet();
            connections.remove(id, this);
        }
    }

    private static final class MutableDirectionCounts {
        private final AtomicLong forwardedBytes = new AtomicLong();
        private final AtomicLong forwardedChunks = new AtomicLong();
        private final AtomicLong discardedBytes = new AtomicLong();
        private final AtomicLong discardedChunks = new AtomicLong();

        private DirectionCounts snapshot() {
            return new DirectionCounts(forwardedBytes.get(), forwardedChunks.get(),
                    discardedBytes.get(), discardedChunks.get());
        }
    }
}
