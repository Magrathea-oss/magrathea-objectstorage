package com.example.magrathea.sambagateway;

import io.grpc.Server;
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.InetSocketAddress;
import java.util.Objects;
import java.util.concurrent.TimeUnit;
import org.springframework.context.SmartLifecycle;

/**
 * Lifecycle-managed Netty gRPC server exposing {@link SambaVfsGatewayServiceImpl} on a
 * dedicated port strictly separate from internal cluster gRPC (G11, D07, ADR 0124).
 */
public final class SambaVfsGatewayGrpcServer implements SmartLifecycle {

    private final SambaGatewayProperties properties;
    private final SambaVfsGatewayServiceImpl service;
    private volatile Server server;
    private volatile boolean running;

    public SambaVfsGatewayGrpcServer(
            SambaGatewayProperties properties,
            SambaVfsGatewayServiceImpl service) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.service = Objects.requireNonNull(service, "service must not be null");
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        try {
            server = NettyServerBuilder.forAddress(new InetSocketAddress(properties.getBindHost(), properties.getPort()))
                    .maxInboundMessageSize(properties.getMaxInboundMessageBytes())
                    .addService(service)
                    .build()
                    .start();
            running = true;
        } catch (IOException ex) {
            throw new UncheckedIOException("Failed to start Samba VFS gRPC gateway server", ex);
        }
    }

    @Override
    public synchronized void stop() {
        if (!running) {
            return;
        }
        running = false;
        Server active = server;
        server = null;
        if (active != null) {
            active.shutdown();
            try {
                if (!active.awaitTermination(5, TimeUnit.SECONDS)) {
                    active.shutdownNow();
                }
            } catch (InterruptedException ex) {
                active.shutdownNow();
                Thread.currentThread().interrupt();
            }
        }
    }

    @Override
    public boolean isRunning() {
        return running;
    }

    public int boundPort() {
        Server active = server;
        if (active == null || !running) {
            throw new IllegalStateException("Samba VFS gRPC gateway server is not running");
        }
        return active.getPort();
    }
}
