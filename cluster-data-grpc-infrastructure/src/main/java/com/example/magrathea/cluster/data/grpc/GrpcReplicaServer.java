package com.example.magrathea.cluster.data.grpc;

import com.example.magrathea.cluster.protocol.v1.*;
import com.example.magrathea.storageengine.cluster.application.*;
import com.google.protobuf.ByteString;
import io.grpc.*;
import io.grpc.netty.shaded.io.grpc.netty.*;
import io.grpc.netty.shaded.io.netty.channel.nio.NioEventLoopGroup;
import io.grpc.netty.shaded.io.netty.channel.socket.nio.NioServerSocketChannel;
import io.grpc.netty.shaded.io.netty.handler.ssl.ClientAuth;
import io.grpc.netty.shaded.io.netty.util.concurrent.EventExecutor;
import io.grpc.stub.*;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.*;
import com.example.magrathea.storageengine.fault.application.FaultInjectionException;
import com.example.magrathea.storageengine.fault.application.LocalFaultDecisionV1;
import com.example.magrathea.storageengine.fault.application.LocalFaultOutcomeV1;
import java.util.concurrent.atomic.AtomicBoolean;

/** Internal Netty-shaded gRPC data server with mTLS and manual stream demand. */
public final class GrpcReplicaServer implements AutoCloseable {
    public static final int FRAME_BYTES = 65_536;
    public static final int MAX_INBOUND_MESSAGE_BYTES = 1_048_576;
    private final Server server;
    private final NioEventLoopGroup bossGroup;
    private final NioEventLoopGroup workerGroup;
    private final ThreadPoolExecutor ioExecutor;
    private final ScheduledExecutorService timer;
    private final ThreadPoolExecutor probeExecutor;
    private final ReplicaFrameFaultAdapter frameFaults;
    private final PeerIdentityInterceptor identityInterceptor;

    public GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                             ReplicaTransferMetrics metrics, Duration slowAcceptance) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance,
                ReplicaTransferLimits.defaults(), ReplicaTransferFaultPlan.none(),
                ReplicaFrameFaultAdapter.disabled(), null);
    }
    public GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                             ReplicaTransferMetrics metrics, Duration slowAcceptance,
                             ReplicaTransferFaultPlan faultPlan) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance,
                ReplicaTransferLimits.defaults(), faultPlan,
                ReplicaFrameFaultAdapter.disabled(), null);
    }
    public GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                             ReplicaTransferMetrics metrics, Duration slowAcceptance,
                             ReplicaTransferLimits limits) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance, limits,
                ReplicaTransferFaultPlan.none(),
                ReplicaFrameFaultAdapter.disabled(), null);
    }
    public GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                             ReplicaTransferMetrics metrics, Duration slowAcceptance,
                             ReplicaTransferLimits limits, ReplicaTransferFaultPlan faultPlan) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance, limits, faultPlan,
                ReplicaFrameFaultAdapter.disabled(), null);
    }

    /** Non-production frame-fault composition; the server depends only on the adapter contract. */
    public GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                             ReplicaTransferMetrics metrics, Duration slowAcceptance,
                             ReplicaTransferLimits limits, ReplicaFrameFaultAdapter frameFaults) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance, limits,
                ReplicaTransferFaultPlan.none(), frameFaults, null);
    }

    /** Production composition with command-bound control-identity time signing. */
    public GrpcReplicaServer(
            InetSocketAddress address,
            ReplicaTlsConfig tls,
            LocalArtifactPort artifacts,
            ReplicaTransferMetrics metrics,
            Duration slowAcceptance,
            ReplicaTransferLimits limits,
            ReplicaTransferFaultPlan faultPlan,
            X509MaintenanceTimeAttestationSigner timeSigner) throws IOException {
        this(address, tls, artifacts, metrics, slowAcceptance, limits,
                faultPlan, ReplicaFrameFaultAdapter.disabled(),
                Objects.requireNonNull(timeSigner, "timeSigner"));
    }

    private GrpcReplicaServer(InetSocketAddress address, ReplicaTlsConfig tls, LocalArtifactPort artifacts,
                              ReplicaTransferMetrics metrics, Duration slowAcceptance,
                              ReplicaTransferLimits limits, ReplicaTransferFaultPlan faultPlan,
                              ReplicaFrameFaultAdapter frameFaults,
                              X509MaintenanceTimeAttestationSigner timeSigner) throws IOException {
        Objects.requireNonNull(tls, "cluster mode requires replica-data mTLS certificate, key, and trust paths");
        this.frameFaults = Objects.requireNonNull(frameFaults, "frameFaults");
        bossGroup = new NioEventLoopGroup(1, Thread.ofPlatform().name("replica-server-boss-", 0).factory());
        workerGroup = new NioEventLoopGroup(2, Thread.ofPlatform().name("replica-server-worker-", 0).factory());
        for (EventExecutor exec : bossGroup) {
            exec.submit(() -> {});
        }
        for (EventExecutor exec : workerGroup) {
            exec.submit(() -> {});
        }
        ioExecutor = new ThreadPoolExecutor(
                2, 2, 0L, TimeUnit.MILLISECONDS,
                new LinkedBlockingQueue<>(),
                Thread.ofPlatform().name("replica-data-io-", 0).factory());
        ioExecutor.prestartAllCoreThreads();
        timer = Executors.newSingleThreadScheduledExecutor(Thread.ofPlatform().name("replica-data-timer-", 0).factory());
        timer.submit(() -> {});
        probeExecutor = new ThreadPoolExecutor(
                1, 1, 0, TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(16),
                Thread.ofPlatform().name("replica-health-probe-", 0).factory(),
                new ThreadPoolExecutor.AbortPolicy());
        probeExecutor.prestartAllCoreThreads();
        var ssl = GrpcSslContexts.forServer(tls.certificateChain().toFile(), tls.privateKey().toFile())
                .trustManager(tls.trustCertificate().toFile()).clientAuth(ClientAuth.REQUIRE).build();
        this.identityInterceptor = new PeerIdentityInterceptor(tls.acceptedPeers());
        var transferService = ServerInterceptors.intercept(
                new Service(tls.localIdentity(), artifacts, metrics, ioExecutor, timer,
                        slowAcceptance, limits, Objects.requireNonNull(faultPlan, "faultPlan"),
                        frameFaults), identityInterceptor);
        var healthService = ServerInterceptors.intercept(
                new HealthService(tls.localIdentity(), artifacts,
                        probeExecutor, timeSigner),
                identityInterceptor);
        server = NettyServerBuilder.forAddress(address)
                .bossEventLoopGroup(bossGroup)
                .workerEventLoopGroup(workerGroup)
                .channelType(NioServerSocketChannel.class)
                .sslContext(ssl)
                .executor(ioExecutor)
                .maxInboundMessageSize(limits.maxInboundMessageBytes())
                .addService(transferService)
                .addService(healthService)
                .build();
    }
    public GrpcReplicaServer start() throws IOException { server.start(); return this; }
    public int port() { return server.getPort(); }
    public void updateAcceptedPeers(java.util.Set<NodeIdentity> peers) {
        identityInterceptor.updateExpected(peers);
    }
    public void admitPeer(NodeIdentity peer) {
        identityInterceptor.admitPeer(peer);
    }
    public int terminalEvidenceFailureCount() {
        return frameFaults.terminalEvidenceFailureCount();
    }
    public String terminalEvidenceStatus() {
        return frameFaults.terminalEvidenceStatus();
    }
    @Override public void close() {
        server.shutdownNow();
        try { server.awaitTermination(5, TimeUnit.SECONDS); } catch (InterruptedException e) { Thread.currentThread().interrupt(); }
        ioExecutor.shutdownNow();
        timer.shutdownNow();
        probeExecutor.shutdownNow();
        bossGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        workerGroup.shutdownGracefully(0, 1, TimeUnit.SECONDS);
        frameFaults.close();
    }

    private static final class HealthService
            extends ClusterHealthServiceGrpc.ClusterHealthServiceImplBase {
        private final NodeIdentity local;
        private final LocalArtifactPort artifacts;
        private final Executor probeExecutor;
        private final X509MaintenanceTimeAttestationSigner timeSigner;

        private HealthService(
                NodeIdentity local,
                LocalArtifactPort artifacts,
                Executor probeExecutor,
                X509MaintenanceTimeAttestationSigner timeSigner) {
            this.local = local;
            this.artifacts = artifacts;
            this.probeExecutor = probeExecutor;
            this.timeSigner = timeSigner;
        }

        @Override
        public void check(HealthCheckRequest request,
                          StreamObserver<HealthCheckResponse> response) {
            boolean expected = request.getExpectedNodeId().equals(local.toString());
            response.onNext(HealthCheckResponse.newBuilder()
                    .setNodeId(local.toString())
                    .setStatus(expected
                            ? HealthCheckResponse.ServingStatus.SERVING
                            : HealthCheckResponse.ServingStatus.NOT_SERVING)
                    .build());
            response.onCompleted();
        }

        @Override
        public void attestTime(
                MaintenanceTimeAttestationRequest request,
                StreamObserver<MaintenanceTimeAttestationResponse> response) {
            if (timeSigner == null) {
                response.onError(Status.UNIMPLEMENTED
                        .withDescription(
                                "maintenance time attestation is not configured")
                        .asRuntimeException());
                return;
            }
            if (!request.getExpectedNodeId().equals(local.toString())) {
                response.onError(Status.PERMISSION_DENIED
                        .withDescription(
                                "maintenance time attestation target identity mismatch")
                        .asRuntimeException());
                return;
            }
            try {
                NodeIdentity requester = PeerIdentityInterceptor.PEER_IDENTITY.get();
                NodeIdentity owner = NodeIdentity.parse(
                        request.getOwnerNodeId());
                if (requester == null || !requester.equals(owner)) {
                    throw Status.PERMISSION_DENIED
                            .withDescription(
                                    "maintenance time challenge owner differs from mTLS peer")
                            .asRuntimeException();
                }
                MaintenanceTimeChallenge.Action action = switch (
                        request.getAction()) {
                    case ACQUIRE -> MaintenanceTimeChallenge.Action.ACQUIRE;
                    case RECOVER_EXPIRED -> MaintenanceTimeChallenge.Action
                            .RECOVER_EXPIRED;
                    case EXPIRE -> MaintenanceTimeChallenge.Action.EXPIRE;
                    default -> throw new IllegalArgumentException(
                            "maintenance time challenge action is unspecified");
                };
                MaintenanceTimeChallenge challenge =
                        new MaintenanceTimeChallenge(
                                action,
                                request.getCommandId(),
                                request.getTaskId(),
                                Instant.ofEpochSecond(
                                        request.getCycleDueEpochSecond(),
                                        request.getCycleDueNano()),
                                owner,
                                request.getProcessSession(),
                                request.getLeaderTerm(),
                                request.getFencingToken(),
                                Instant.ofEpochSecond(
                                        request.getDeadlineEpochSecond(),
                                        request.getDeadlineNano()));
                MaintenanceTimeAttestation attestation =
                        timeSigner.attest(challenge);
                response.onNext(MaintenanceTimeAttestationResponse.newBuilder()
                        .setNodeId(attestation.signer().toString())
                        .setObservedAtEpochSecond(
                                attestation.observedAt().getEpochSecond())
                        .setObservedAtNano(attestation.observedAt().getNano())
                        .setCertificateDer(ByteString.copyFrom(
                                attestation.certificateDer()))
                        .setSignature(ByteString.copyFrom(
                                attestation.signature()))
                        .build());
                response.onCompleted();
            } catch (StatusRuntimeException rejected) {
                response.onError(rejected);
            } catch (IllegalArgumentException rejected) {
                response.onError(Status.INVALID_ARGUMENT
                        .withDescription(
                                "maintenance time challenge is invalid")
                        .asRuntimeException());
            } catch (RuntimeException failed) {
                response.onError(Status.INTERNAL
                        .withDescription(
                                "maintenance time attestation failed")
                        .asRuntimeException());
            }
        }

        @Override
        public void attestTimeV2(
                MaintenanceTimeAttestationV2Request request,
                StreamObserver<MaintenanceTimeAttestationResponse> response) {
            if (timeSigner == null) {
                response.onError(Status.UNIMPLEMENTED
                        .withDescription(
                                "maintenance time v2 attestation is not configured")
                        .asRuntimeException());
                return;
            }
            if (!request.getExpectedNodeId().equals(local.toString())) {
                response.onError(Status.PERMISSION_DENIED
                        .withDescription(
                                "maintenance time v2 attestation target identity mismatch")
                        .asRuntimeException());
                return;
            }
            try {
                NodeIdentity requester = PeerIdentityInterceptor.PEER_IDENTITY.get();
                NodeIdentity owner = NodeIdentity.parse(
                        request.getOwnerNodeId());
                if (requester == null || !requester.equals(owner)) {
                    throw Status.PERMISSION_DENIED
                            .withDescription(
                                    "maintenance time v2 challenge owner differs from mTLS peer")
                            .asRuntimeException();
                }
                MaintenanceTimeChallengeV2 challenge =
                        new MaintenanceTimeChallengeV2(
                                request.getCommandId(),
                                request.getTaskId(),
                                request.getUploadId(),
                                owner,
                                request.getProcessSession(),
                                request.getLeaderTerm(),
                                request.getFencingToken(),
                                Instant.ofEpochSecond(
                                        request.getCycleDueEpochSecond(),
                                        request.getCycleDueNano()),
                                Instant.ofEpochSecond(
                                        request.getDeadlineEpochSecond(),
                                        request.getDeadlineNano()),
                                request.getExpectedRevision(),
                                request.getPolicyVersion(),
                                request.getPolicyDigest().toByteArray());
                MaintenanceTimeAttestation attestation =
                        timeSigner.attest(challenge);
                response.onNext(MaintenanceTimeAttestationResponse.newBuilder()
                        .setNodeId(attestation.signer().toString())
                        .setObservedAtEpochSecond(
                                attestation.observedAt().getEpochSecond())
                        .setObservedAtNano(attestation.observedAt().getNano())
                        .setCertificateDer(ByteString.copyFrom(
                                attestation.certificateDer()))
                        .setSignature(ByteString.copyFrom(
                                attestation.signature()))
                        .build());
                response.onCompleted();
            } catch (StatusRuntimeException rejected) {
                response.onError(rejected);
            } catch (IllegalArgumentException rejected) {
                response.onError(Status.INVALID_ARGUMENT
                        .withDescription(
                                "maintenance time v2 challenge is invalid")
                        .asRuntimeException());
            } catch (RuntimeException failed) {
                response.onError(Status.INTERNAL
                        .withDescription(
                                "maintenance time v2 attestation failed")
                        .asRuntimeException());
            }
        }

        @Override
        public void probeArtifact(
                ArtifactProbeRequest request,
                StreamObserver<ArtifactProbeResponse> response) {
            if (!request.getExpectedNodeId().equals(local.toString())) {
                response.onError(Status.PERMISSION_DENIED
                        .withDescription("artifact probe target identity mismatch")
                        .asRuntimeException());
                return;
            }
            try {
                probeExecutor.execute(() -> {
                    try {
                        LocalArtifactPort.ArtifactProbe probe =
                                artifacts.probePublished(
                                        request.getArtifactId(),
                                        request.getExpectedLength(),
                                        request.getExpectedSha256());
                        ArtifactProbeResponse.ProbeStatus status = switch (
                                probe.status()) {
                            case MISSING -> ArtifactProbeResponse.ProbeStatus.MISSING;
                            case EXACT -> ArtifactProbeResponse.ProbeStatus.EXACT;
                            case INVALID -> ArtifactProbeResponse.ProbeStatus.INVALID;
                        };
                        response.onNext(ArtifactProbeResponse.newBuilder()
                                .setNodeId(local.toString())
                                .setStatus(status)
                                .setActualLength(probe.actualLength())
                                .setActualSha256(probe.actualSha256())
                                .build());
                        response.onCompleted();
                    } catch (Throwable failure) {
                        response.onError(Status.INTERNAL
                                .withDescription("bounded artifact probe failed")
                                .asRuntimeException());
                    }
                });
            } catch (RejectedExecutionException saturated) {
                response.onError(Status.RESOURCE_EXHAUSTED
                        .withDescription("bounded artifact probe executor is full")
                        .asRuntimeException());
            }
        }
    }

    private static final class Service extends ReplicaTransferServiceGrpc.ReplicaTransferServiceImplBase {
        private final NodeIdentity local; private final LocalArtifactPort artifacts; private final ReplicaTransferMetrics metrics;
        private final Executor executor; private final ScheduledExecutorService timer; private final Duration slowAcceptance; private final ReplicaTransferLimits limits;
        private final ReplicaTransferFaultPlan faultPlan;
        private final ReplicaFrameFaultAdapter frameFaults;
        Service(NodeIdentity local, LocalArtifactPort artifacts, ReplicaTransferMetrics metrics, Executor executor,
                ScheduledExecutorService timer, Duration slowAcceptance, ReplicaTransferLimits limits,
                ReplicaTransferFaultPlan faultPlan, ReplicaFrameFaultAdapter frameFaults) {
            this.local=local; this.artifacts=artifacts; this.metrics=metrics; this.executor=executor; this.timer=timer; this.slowAcceptance=slowAcceptance; this.limits=limits; this.faultPlan=faultPlan;this.frameFaults=frameFaults;
        }
        @Override public StreamObserver<StageReplicaRequest> stage(StreamObserver<StageReplicaResponse> responseObserver) {
            ServerCallStreamObserver<StageReplicaResponse> response=(ServerCallStreamObserver<StageReplicaResponse>)responseObserver;
            response.disableAutoRequest();
            AtomicBoolean terminal=new AtomicBoolean();
            class Receiver implements StreamObserver<StageReplicaRequest> {
                LocalArtifactPort.Sink sink; TransferRequest request; boolean metadata; long frames; ScheduledFuture<?> idle;
                final long retryAttempt = 1;
                final List<LocalFaultDecisionV1> frameDecisions = new ArrayList<>();
                boolean outcomesRecorded;
                boolean cancelled() { return terminal.get() || response.isCancelled(); }
                void demand() { if (!cancelled()) { metrics.requested(); idle=timer.schedule(()->fail(Status.DEADLINE_EXCEEDED.withDescription("replica stream idle timeout"), LocalFaultOutcomeV1.PipelineOutcome.CANCELLED),limits.idleTimeout().toNanos(),TimeUnit.NANOSECONDS); response.request(1); } }
                public void onNext(StageReplicaRequest part) {
                    if(idle!=null)idle.cancel(false); metrics.accepted();
                    try {
                        if (!metadata) {
                            if (!part.hasMetadata()) throw new TransferException(TransferError.PROTOCOL_ERROR, "metadata must be first");
                            var m=part.getMetadata();
                            if (!m.getTargetNodeId().equals(local.toString())) throw new TransferException(TransferError.IDENTITY_MISMATCH, "target identity mismatch");
                            request=faultPlan.rewrite(new TransferRequest(m.getOperationId(),m.getArtifactId(),local,m.getExpectedLength(),m.getExpectedSha256().toByteArray(),m.getTopologyEpoch(),m.getPolicyEpoch(),Duration.ofDays(1)));
                            sink=artifacts.beginUnpublished(request); metadata=true;
                        } else {
                            if (!part.hasPayload()) throw new TransferException(TransferError.PROTOCOL_ERROR, "payload expected");
                            var p=part.getPayload(); int size=p.getPayload().size();
                            if (size > limits.maxFrameBytes()) throw new TransferException(TransferError.FRAME_TOO_LARGE, "payload frame exceeds 64KiB");
                            if (!slowAcceptance.isZero()) Thread.sleep(slowAcceptance.toMillis());
                            long occurrence = ++frames;
                            try (ReplicaFrameFaultAdapter.OwnedFrame owned = frameFaults.map(
                                    request, retryAttempt, occurrence, p.getOffset(),
                                    p.getPayload().asReadOnlyByteBuffer())) {
                                frameDecisions.add(owned.decision());
                                faultPlan.beforePayload(request, p.getOffset(), size);
                                if (cancelled()) return;
                                long deliveredOffset = faultPlan.deliveredOffset(
                                        request, p.getOffset(), size);
                                int deliveryCount = faultPlan.deliveryCount(
                                        request, p.getOffset(), size);
                                if (deliveryCount < 1 || deliveryCount > 2) {
                                    throw new TransferException(TransferError.PROTOCOL_ERROR,
                                            "receiver delivery count must be 1 or 2");
                                }
                                for (int delivery = 0; delivery < deliveryCount; delivery++) {
                                    if (cancelled()) return;
                                    sink.accept(deliveredOffset, owned.bytes().asReadOnlyBuffer());
                                }
                            }
                            metrics.frame(size);
                        }
                        demand();
                    } catch (InterruptedException e) { Thread.currentThread().interrupt(); fail(Status.CANCELLED.withCause(e), LocalFaultOutcomeV1.PipelineOutcome.CANCELLED); }
                    catch (Throwable failure) { fail(status(failure),
                            LocalFaultOutcomeV1.PipelineOutcome.FAILED); }
                }
                public void onError(Throwable failure) { if(idle!=null)idle.cancel(false); metrics.closed(); abort(); }
                public void onCompleted() {
                    if(idle!=null)idle.cancel(false); metrics.closed();
                    if (cancelled()) return;
                    try {
                        if (sink == null) throw new TransferException(TransferError.PROTOCOL_ERROR, "metadata missing");
                        frameDecisions.addAll(frameFaults.complete(request, retryAttempt, frames,
                                request.expectedLength()));
                        TransferResult r=sink.publish();
                        terminalEvidence(LocalFaultOutcomeV1.PipelineOutcome.COMMITTED);
                        terminal.set(true);
                        response.onNext(StageReplicaResponse.newBuilder().setOperationId(r.operationId()).setArtifactId(r.artifactId())
                                .setNodeId(r.node().toString()).setDurableLength(r.durableLength()).setDurableSha256(ByteString.copyFrom(r.durableSha256()))
                                .setTopologyEpoch(r.topologyEpoch()).setPolicyEpoch(r.policyEpoch()).build()); response.onCompleted();
                    } catch (Throwable failure) { fail(status(failure),
                            LocalFaultOutcomeV1.PipelineOutcome.REJECTED); }
                }
                void terminalEvidence(LocalFaultOutcomeV1.PipelineOutcome outcome) {
                    if (outcomesRecorded) return;
                    for (LocalFaultDecisionV1 decision : frameDecisions) {
                        frameFaults.recordTerminal(decision, outcome);
                    }
                    outcomesRecorded = true;
                }
                void fail(Status status, LocalFaultOutcomeV1.PipelineOutcome outcome) {
                    if (terminal.compareAndSet(false,true)) {
                        if(idle!=null)idle.cancel(false); metrics.closed();
                        try { terminalEvidence(outcome); }
                        catch (Throwable evidenceFailure) { status = status(evidenceFailure); }
                        if(sink!=null)sink.abort(); response.onError(status.asRuntimeException());
                    }
                }
                void abort() {
                    if (idle != null) idle.cancel(false);
                    if (terminal.compareAndSet(false, true)) {
                        try {
                            terminalEvidence(LocalFaultOutcomeV1.PipelineOutcome.CANCELLED);
                        } catch (RuntimeException evidenceFailure) {
                            // The peer may already be gone; frameFaults retains the terminal status.
                        } finally {
                            if (sink != null) sink.abort();
                        }
                    }
                }
            }
            Receiver receiver=new Receiver();
            response.setOnCancelHandler(receiver::abort);
            receiver.demand();
            return receiver;
        }

        @Override public void read(ReadReplicaRequest request, StreamObserver<ReplicaPayloadFrame> observer) {
            ServerCallStreamObserver<ReplicaPayloadFrame> out=(ServerCallStreamObserver<ReplicaPayloadFrame>)observer;
            AtomicBoolean draining=new AtomicBoolean(); AtomicBoolean done=new AtomicBoolean();
            try {
                LocalArtifactPort.Source source=artifacts.openPublished(request.getArtifactId());
                class Drain implements Runnable { long offset;
                    public void run() {
                        if (!draining.compareAndSet(false,true)) return;
                        try {
                            while (!done.get() && out.isReady()) {
                                ByteBuffer bytes=ByteBuffer.allocate(limits.maxFrameBytes()); int n=source.read(bytes);
                                if(n<0){done.set(true);source.close();out.onCompleted();break;}
                                bytes.flip(); byte[] payload=new byte[n];bytes.get(payload); metrics.readyFrame();
                                out.onNext(ReplicaPayloadFrame.newBuilder().setOffset(offset).setPayload(ByteString.copyFrom(payload)).build());offset+=n;
                            }
                        } catch(Throwable failure){done.set(true);try{source.close();}catch(IOException ignored){}out.onError(status(failure).asRuntimeException());}
                        finally { draining.set(false); if(!done.get()&&out.isReady()) executor.execute(this); }
                    }
                }
                Drain drain=new Drain(); out.setOnReadyHandler(()->executor.execute(drain)); out.setOnCancelHandler(()->{done.set(true);try{source.close();}catch(IOException ignored){}}); executor.execute(drain);
            } catch(IOException failure){observer.onError(Status.NOT_FOUND.withCause(failure).asRuntimeException());}
        }
        private static Status status(Throwable failure) {
            if(failure instanceof TransferException t) return (switch(t.error()) {
                case CANCELLED -> Status.CANCELLED; case DEADLINE_EXCEEDED -> Status.DEADLINE_EXCEEDED;
                case IDENTITY_MISMATCH, UNTRUSTED_PEER -> Status.PERMISSION_DENIED;
                case ARTIFACT_CONFLICT -> Status.ALREADY_EXISTS; default -> Status.INVALID_ARGUMENT;
            }).withDescription(failure.getMessage());
            if (failure instanceof FaultInjectionException) {
                return Status.FAILED_PRECONDITION.withDescription(failure.getMessage())
                        .withCause(failure);
            }
            return Status.INTERNAL.withDescription(failure.getMessage()).withCause(failure);
        }
    }
}
