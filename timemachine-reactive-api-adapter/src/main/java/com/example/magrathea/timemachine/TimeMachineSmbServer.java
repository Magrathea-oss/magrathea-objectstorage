package com.example.magrathea.timemachine;

import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import io.netty.handler.codec.LengthFieldBasedFrameDecoder;
import java.net.InetSocketAddress;
import java.time.Duration;
import java.util.List;
import java.util.Objects;
import org.springframework.context.SmartLifecycle;
import reactor.core.publisher.Mono;
import reactor.netty.DisposableServer;
import reactor.netty.tcp.TcpServer;

/**
 * Lifecycle-managed pure-Java Reactor Netty Direct-TCP SMB2/SMB3 + Apple {@code AAPL}
 * Time Machine inbound server ({@code timemachine-reactive-api-adapter}).
 */
public final class TimeMachineSmbServer implements SmartLifecycle {

    private final TimeMachineProperties properties;
    private final TimeMachineSmbProtocolDispatcher dispatcher;
    private final TimeMachineS3Bridge s3Bridge;
    private volatile DisposableServer server;
    private volatile TimeMachineMdnsResponder mdnsResponder;

    TimeMachineSmbServer(
            TimeMachineProperties properties,
            TimeMachineSmbProtocolDispatcher dispatcher,
            TimeMachineS3Bridge s3Bridge) {
        this.properties = Objects.requireNonNull(properties, "properties must not be null");
        this.dispatcher = Objects.requireNonNull(dispatcher, "dispatcher must not be null");
        this.s3Bridge = Objects.requireNonNull(s3Bridge, "s3Bridge must not be null");
    }

    @Override
    public synchronized void start() {
        if (server != null) {
            return;
        }
        int maxFrame = Math.max(1024 * 1024, properties.getMaxFrameBytes());
        this.server = TcpServer.create()
                .host(properties.getBindHost())
                .port(properties.getPort())
                .doOnConnection(conn -> conn.addHandlerLast(
                        "smb2NetbiosFrameDecoder",
                        new LengthFieldBasedFrameDecoder(maxFrame, 1, 3, 0, 4)))
                .handle((inbound, outbound) -> {
                    TimeMachineSmbProtocolDispatcher.ConnectionContext ctx = dispatcher.newConnectionContext();
                    return outbound.send(
                            inbound.receive()
                                    .map(TimeMachineSmbServer::readBytes)
                                    .concatMap(frame -> dispatcher.handleNetbiosFrame(ctx, frame)
                                            .timeout(Duration.ofMillis(properties.getOperationTimeoutMillis())))
                                    .filter(resp -> resp.length > 0)
                                    .map(Unpooled::wrappedBuffer)
                                    .doFinally(sig -> ctx.closeAllHandles()))
                            .neverComplete()
                            .onErrorResume(err -> Mono.empty());
                })
                .bindNow();
        if (properties.isMdnsEnabled()) {
            TimeMachineMdnsResponder responder = new TimeMachineMdnsResponder(
                    properties.getMdnsBindHost(),
                    properties.getMdnsPort(),
                    properties.getMdnsAdvertiseAddress(),
                    () -> buildBonjourDescriptor().block(Duration.ofSeconds(5)));
            responder.start();
            this.mdnsResponder = responder;
        }
    }

    @Override
    public synchronized void stop() {
        TimeMachineMdnsResponder mdns = this.mdnsResponder;
        this.mdnsResponder = null;
        if (mdns != null) {
            mdns.stop();
        }
        DisposableServer running = this.server;
        this.server = null;
        if (running != null) {
            running.disposeNow(Duration.ofSeconds(5));
        }
        dispatcher.clearDetachedHandles();
    }

    @Override
    public boolean isRunning() {
        return server != null && !server.isDisposed();
    }

    public int listeningPort() {
        DisposableServer running = this.server;
        if (running == null) {
            throw new IllegalStateException("TimeMachineSmbServer is not running");
        }
        if (running.address() instanceof InetSocketAddress inet) {
            return inet.getPort();
        }
        return running.port();
    }

    public boolean isMdnsRunning() {
        TimeMachineMdnsResponder mdns = this.mdnsResponder;
        return mdns != null && mdns.isRunning();
    }

    public int mdnsListeningPort() {
        TimeMachineMdnsResponder mdns = this.mdnsResponder;
        if (mdns == null || !mdns.isRunning()) {
            throw new IllegalStateException("TimeMachineMdnsResponder is not running");
        }
        return mdns.listeningPort();
    }

    /**
     * Produces the authoritative Apple Bonjour {@code _adisk._tcp.local.} ({@code adVF=0x82})
     * and {@code _device-info._tcp.local.} descriptor for all active or configured Time Machine buckets.
     */
    public Mono<TimeMachineBonjourDescriptor> buildBonjourDescriptor() {
        int port = isRunning() ? listeningPort() : properties.getPort();
        List<String> configured = properties.getAdvertisedBuckets();
        Mono<List<String>> sharesMono = configured.isEmpty()
                ? s3Bridge.listBucketNames()
                : Mono.just(configured);
        return sharesMono.map(shares -> TimeMachineBonjourDescriptor.forBuckets(
                properties.getServerName(), port, properties.getModelCode(), shares));
    }

    private static byte[] readBytes(ByteBuf buf) {
        byte[] out = new byte[buf.readableBytes()];
        buf.readBytes(out);
        return out;
    }
}
